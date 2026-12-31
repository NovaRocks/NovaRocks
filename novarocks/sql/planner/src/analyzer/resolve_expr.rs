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

use std::rc::Rc;
#[cfg(test)]
use std::sync::Arc;

use crate::parser::expression_for_diagnostic;
use arrow::datatypes::{DataType, TimeUnit};
use novarocks_expression::typing::NodeShape;
use novarocks_sql_parser::Span;
use novarocks_sql_parser::ast;
use novarocks_sql_parser::printer::print_object_name;

use crate::analysis::*;
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};

use super::function_name::lookup_name;
use super::functions::*;
use super::helpers::expr_display_name;
use super::scope::AnalyzerScope;

/// Ordinary aggregations inside OVER belong to the enclosing SELECT, including offsets.
fn window_inputs(spec: &ast::WindowSpecification) -> impl Iterator<Item = &ast::Expr> {
    spec.partition_by
        .iter()
        .chain(
            spec.order_by
                .iter()
                .flat_map(|order| &order.items)
                .map(|item| &item.sort_key),
        )
        .chain(
            spec.window_frame
                .iter()
                .flat_map(|frame| {
                    std::iter::once(&frame.start_bound).chain(frame.end_bound.as_ref())
                })
                .filter_map(|bound| match bound {
                    ast::WindowFrameBound::Preceding(value, _)
                    | ast::WindowFrameBound::Following(value, _) => value.as_ref(),
                    ast::WindowFrameBound::CurrentRow(_) => None,
                }),
        )
}

/// A named window is bound against FROM once. A chain of definitions can
/// share the evaluation of inherited keys across calls.
#[derive(Clone, Default)]
pub(super) struct ResolvedWindow {
    key_sources: crate::analysis::WindowKeySources,
    partition_by: Rc<Vec<TypedExpr>>,
    order_by: Rc<Vec<SortItem>>,
    frame: Option<WindowFrame>,
    // Keep explicit syntax even for a deferred offset.
    frame_span: Option<Span>,
    has_aggregate: bool,
    subqueries: Rc<Vec<SubqueryInfo>>,
}

/// Expression positions that admit no aggregate, window or grouping call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ScalarSite {
    AggregateFilter,
    Policy,
    JsonTableInput,
    JsonTableParameter,
    JsonTableDefault,
    PivotValue,
    GroupBy,
}

impl ScalarSite {
    const fn message(self) -> &'static str {
        match self {
            Self::AggregateFilter => "Aggregate FILTER must contain only scalar expressions",
            Self::Policy => "Policy must contain only scalar expressions",
            Self::JsonTableInput => {
                "JSON_TABLE input expression cannot contain aggregations, window functions or grouping operations"
            }
            Self::JsonTableParameter => {
                "JSON_TABLE path parameter cannot contain aggregations, window functions or grouping operations"
            }
            Self::JsonTableDefault => {
                "default expression for JSON_TABLE column cannot contain aggregations, window functions or grouping operations"
            }
            Self::PivotValue => {
                "PIVOT IN clause cannot contain aggregations, window functions or grouping operations"
            }
            Self::GroupBy => {
                "GROUP BY clause cannot contain aggregations, window functions or grouping operations"
            }
        }
    }
}

fn boolean_connective(
    left: TypedExpr,
    op: crate::common::BooleanOp,
    right: TypedExpr,
) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(
            DataType::Boolean,
            left.value_type.nullable() || right.value_type.nullable(),
        ),
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(left),
            op,
            right: novarocks_sql_parser::ast::AstBox::new(right),
        },
    }
}

pub(crate) fn unsupported_predicate_reason(node: &ast::PredicatedExpr) -> Option<&'static str> {
    match &node.predicate {
        ast::Predicate::In(p) => match &p.value_list {
            ast::Expr::InList(list) if !list.values.is_empty() => None,
            ast::Expr::Subquery(_) => None,
            _ => Some("IN predicates require a nonempty value list or a subquery"),
        },
        ast::Predicate::Overlaps(_) => Some("OVERLAPS predicates are not supported"),
        ast::Predicate::Match(_) => Some("MATCH predicates are not supported"),
        _ => None,
    }
}

pub(crate) fn unsupported_call_facts(call: &ast::FunctionCall) -> Option<&'static str> {
    if call.processing_mode.is_some() {
        return Some("function processing modes are not supported");
    }
    if call
        .arguments
        .iter()
        .any(|argument| argument.name.is_some())
    {
        return Some("named function arguments are not supported");
    }
    None
}

pub(crate) fn unsupported_window_frame_reason(frame: &ast::WindowFrame) -> Option<&'static str> {
    if !frame.measures.is_empty()
        || frame.after_match_skip_to.is_some()
        || frame.pattern_search_mode.is_some()
        || frame.pattern.is_some()
        || !frame.subsets.is_empty()
        || !frame.variable_definitions.is_empty()
    {
        return Some("pattern recognition in window frames is not supported");
    }
    None
}

pub(crate) fn unsupported_control_expression_reason(
    expression: &ast::Expr,
) -> Option<&'static str> {
    let clauses = match expression {
        ast::Expr::SearchedCase(case) => Some(case.when_clauses.as_slice()),

        ast::Expr::Unique(_) => return Some("UNIQUE subquery predicates are not supported"),
        ast::Expr::WindowOperation(_) => return Some("window operations are not supported"),
        ast::Expr::FunctionCall(call) => {
            if let Some(reason) = unsupported_call_facts(call) {
                return Some(reason);
            }
            if let Some(reason) = call.window.as_ref().and_then(|window| match window {
                ast::Window::Specification(specification) => specification
                    .window_frame
                    .as_ref()
                    .and_then(unsupported_window_frame_reason),
                ast::Window::Reference(_) => None,
            }) {
                return Some(reason);
            }
            None
        }
        ast::Expr::Dereference(node) if node.field.is_none() => {
            return Some("label-only dereference expressions are not supported");
        }
        ast::Expr::ArrayWildcardSubscript(_) => {
            return Some("array wildcard subscripts are not supported");
        }
        ast::Expr::Exists(exists) if !matches!(exists.subquery, ast::Expr::Subquery(_)) => {
            return Some("EXISTS requires a subquery expression");
        }
        _ => None,
    };
    if clauses.is_some_and(|clauses| {
        clauses
            .iter()
            .any(|clause| matches!(clause.match_value, ast::WhenMatch::Partial(_)))
    }) {
        Some("partial CASE predicates are not supported")
    } else {
        None
    }
}

#[cfg(test)]
fn string_literal_expr(value: String, span: Span) -> ast::Expr {
    ast::Expr::Literal(ast::Literal {
        kind: ast::LiteralKind::String(value),
        span,
    })
}

/// Neutral facts for the original function author. Dedicated syntax supplies
/// an explicit builtin; ordinary calls retain their actual metadata owner.

#[derive(Clone, Copy)]
struct FunctionMetadata<'a> {
    original: Option<&'a ast::FunctionCall>,
    span: Span,
    distinct: bool,
    order_by: Option<&'a ast::OrderBy>,
    window: Option<&'a ast::Window>,
    null_treatment: Option<ast::NullTreatment>,
}
impl FunctionMetadata<'_> {
    /// `lookup` stands in for syntax that has no written function name.
    fn unknown_function(&self, lookup: &str) -> AnalyzeError {
        let name = self
            .original
            .map_or_else(|| lookup.to_owned(), |call| print_object_name(&call.name));
        AnalyzeError::unknown_function(format!("Unknown function: {name}"), self.span)
    }

    fn is_plain_call(&self) -> bool {
        self.original.is_some_and(|call| call.filter.is_none())
            && !self.distinct
            && self.window.is_none()
            && self.order_by.is_none()
            && self.null_treatment.is_none()
    }

    fn check_argument_count(&self, name: &str) -> Result<(), AnalyzeError> {
        // Trino 484 ExpressionAnalyzer checks the SQL call after resolution.
        if self.original.is_some_and(|call| call.arguments.len() > 127) {
            return Err(AnalyzeError::too_many_arguments(
                format!("Too many arguments for function call {name}()"),
                self.span,
            ));
        }
        Ok(())
    }
}

fn unsupported_remaining_root(expr: &ast::Expr) -> bool {
    matches!(
        expr,
        ast::Expr::MethodCall(_) | ast::Expr::StaticMethodCall(_) | ast::Expr::CurrentPath(_)
    )
}

impl<'a> super::AnalyzerContext<'a> {
    /// Analyze a single expression and produce a TypedExpr.
    #[recursive::recursive]
    pub(super) fn analyze_expr(
        &self,
        expr: &ast::Expr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        self.check_control()?;
        if let Some(pattern) = scope.pattern()
            && let Some(read) = self.analyze_pattern_value(expr, pattern, scope)?
        {
            return Ok(read);
        }
        if scope.inside_lambda() {
            let relation = match expr {
                ast::Expr::Subquery(_) | ast::Expr::Exists(_) => true,
                ast::Expr::Unary(unary) => {
                    matches!(unary.expression.as_ref(), ast::Expr::Exists(_))
                }
                ast::Expr::Predicated(node) => {
                    matches!(&node.predicate, ast::Predicate::QuantifiedComparison(_))
                        || matches!(
                            &node.predicate,
                            ast::Predicate::In(input) if matches!(input.value_list, ast::Expr::Subquery(_))
                        )
                }
                _ => false,
            };
            if relation {
                return Err(AnalyzeError::unsupported_expression(
                    "Subqueries are not supported in lambda bodies",
                    expr.span(),
                ));
            }
            if matches!(
                expr,
                ast::Expr::GroupingOperation(_) | ast::Expr::WindowOperation(_)
            ) {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::ExpressionNotScalar,
                    "Lambda bodies must contain only scalar expressions",
                    expr.span(),
                ));
            }
        }
        if let ast::Expr::Parameter(parameter) = expr {
            return self.analyze_prepared_parameter(parameter);
        }
        if matches!(
            expr,
            ast::Expr::CurrentCatalog(_) | ast::Expr::CurrentSchema(_) | ast::Expr::CurrentUser(_)
        ) {
            return self.type_session_expression(expr);
        }
        // Direct expression admission precedes its own CV lookup. This is not
        // a whole-tree prepass over opaque declaration shortcuts.
        if unsupported_remaining_root(expr) {
            return Err(AnalyzeError::unsupported_expression(
                "expression profile is not supported",
                expr.span(),
            ));
        }
        if let Some(reason) = unsupported_control_expression_reason(expr) {
            return Err(AnalyzeError::unsupported_expression(reason, expr.span()));
        }
        let resolved = match self
            .materialized_values
            .and_then(|source| source.constant_at(expr))
        {
            Some(_) if matches!(expr, ast::Expr::FunctionCall(call) if lookup_name(&call.name).is_some_and(|name| self.function_catalog.session_scalar(&name).is_some())) =>
            {
                // A materialized scalar must never replace the current caller.
                self.analyze_expr_impl(expr, scope)?
            }
            Some(value) => TypedExpr {
                kind: ExprKind::Constant(value.clone()),
                value_type: value.value_type().clone(),
            },
            None => self.analyze_expr_impl(expr, scope)?,
        };
        self.check_control()?;
        // Borrow only this root's original authored binding. Child analysis has
        // already used this same recursion; do not rescan or rebind its graph.
        let binding = match &resolved.kind {
            ExprKind::FunctionCall { binding, .. } | ExprKind::WindowCall { binding, .. } => {
                Some(binding)
            }
            ExprKind::AggregateCall { resolved, .. } => Some(resolved),
            _ => None,
        };
        if let Some(binding) = binding {
            self.function_catalog
                .admit_authored_environment_observed(binding, self.control)
                .map_err(|error| {
                    AnalyzeError::function_binding(error).at_type_mismatch(expr.span())
                })?;
        }
        Ok(resolved)
    }

    fn analyze_prepared_parameter(
        &self,
        parameter: &ast::Parameter,
    ) -> Result<TypedExpr, AnalyzeError> {
        let parameters = self
            .prepared_parameters
            .filter(|parameters| parameters.ordinal(parameter.span).is_some())
            .ok_or_else(|| {
                AnalyzeError::unsupported_expression(
                    "Parameter has no binding in this statement",
                    parameter.span,
                )
            })?;
        if parameters.is_description() {
            let ordinal = parameters
                .ordinal(parameter.span)
                .expect("validated occurrence");
            return self
                .factory
                .borrow()
                .prepared_description
                .as_ref()
                .ok_or_else(|| {
                    AnalyzeError::internal("Unknown parameter outside description analysis")
                })?
                .parameter(ordinal);
        }
        let argument = parameters
            .argument_at(parameter.span)
            .expect("validated parameter ordinal");
        let source_sql = parameters
            .argument_sql()
            .expect("validated argument source");
        self.analyze_expr(argument, &self.new_scope())
            .map_err(|error| error.in_expression_source(source_sql.clone()))
    }

    #[recursive::recursive]
    fn analyze_expr_impl(
        &self,
        expr: &ast::Expr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        if let ast::Expr::Row(row) = expr {
            for _ in &row.fields {
                self.check_control()?;
            }
        }
        if let ast::Expr::Extract(extract) = expr {
            let operand = self.analyze_expr(&extract.expression, scope)?;
            return self.type_extract(extract.field, operand, extract.span);
        }
        if let Some(call) = novarocks_sql_parser::canonical_call(expr)
            .map_err(|error| AnalyzeError::unsupported_expression(error.message, error.span))?
        {
            return self.analyze_syntax_function(call, scope);
        }

        match expr {
            ast::Expr::Trim(_)
            | ast::Expr::Row(_)
            | ast::Expr::If(_)
            | ast::Expr::NullIf(_)
            | ast::Expr::Coalesce(_)
            | ast::Expr::Try(_)
            | ast::Expr::Format(_)
            | ast::Expr::Overlay(_)
            | ast::Expr::Extract(_) => unreachable!("canonical syntax call was already mapped"),
            ast::Expr::JsonQuery(node) => self.analyze_json_query_syntax(node, scope),
            ast::Expr::JsonObject(node) => self.analyze_json_object_syntax(node, scope),
            ast::Expr::JsonArray(node) => self.analyze_json_array_syntax(node, scope),
            ast::Expr::JsonConstructor(node) => self.analyze_json_constructor_syntax(node, scope),
            ast::Expr::JsonSerialize(node) => self.analyze_json_serialize_syntax(node, scope),
            ast::Expr::JsonExists(node) => self.analyze_json_exists_syntax(node, scope),
            ast::Expr::JsonValue(node) => self.analyze_json_value_syntax(node, scope),

            // Simple column reference
            ast::Expr::Identifier(ident) => {
                if let Some(parameter) = scope.lambda_parameter(&ident.value) {
                    return Ok(parameter);
                }
                let (column_id, value_type) = scope.resolve_at(None, &ident.value, ident.span)?;
                Ok(TypedExpr {
                    kind: ExprKind::ColumnRef {
                        column_id,
                        qualifier: None,
                        column: ident.value.to_lowercase(),
                    },
                    value_type,
                })
            }

            ast::Expr::GroupingOperation(node) => self.analyze_grouping_operation(node, scope),
            ast::Expr::IntervalValueExpression(node) => {
                let left = self.analyze_expr(&node.left, scope)?;
                let right = self.analyze_expr(&node.right, scope)?;
                let [left_type, right_type, target] =
                    novarocks_expression::typing::qualified_datetime_difference(
                        &left.value_type,
                        &right.value_type,
                        &node.data_type,
                    )
                    .map_err(|error| {
                        super::expression_typing::analyze_typing_error(error, node.span)
                    })?;
                let left = self.cast_to_value_type(left, left_type, node.left.span())?;
                let right = self.cast_to_value_type(right, right_type, node.right.span())?;
                let difference = self.analyze_binary_operator(
                    novarocks_scalar_types::OperatorFunction::Subtract,
                    left,
                    right,
                    node.span,
                )?;
                self.cast_to_value_type(difference, target, node.span)
            }
            ast::Expr::AtLocal(node) => {
                let source = self.analyze_expr(&node.value, scope)?;
                self.type_at_zone(source, None, node.span)
            }
            ast::Expr::AtTimeZone(node) => {
                let source = self.analyze_expr(&node.value, scope)?;
                let zone = self.analyze_expr(&node.time_zone, scope)?;
                self.type_at_zone(source, Some(zone), node.span)
            }
            ast::Expr::CurrentDate(_)
            | ast::Expr::CurrentTime(_)
            | ast::Expr::CurrentTimestamp(_)
            | ast::Expr::LocalTime(_)
            | ast::Expr::LocalTimestamp(_) => self.type_clock(expr),
            ast::Expr::CurrentCatalog(_)
            | ast::Expr::CurrentSchema(_)
            | ast::Expr::CurrentUser(_) => self.type_session_expression(expr),
            ast::Expr::MethodCall(_)
            | ast::Expr::StaticMethodCall(_)
            | ast::Expr::CurrentPath(_) => Err(AnalyzeError::unsupported_expression(
                "expression profile is not supported",
                expr.span(),
            )),
            ast::Expr::Literal(value) => self.type_literal(value),

            ast::Expr::Array(array) => self.analyze_array_literal(array, scope),
            ast::Expr::Binary(binary) => self.analyze_binary_op(binary, scope),

            ast::Expr::Logical(logical) => self.analyze_boolean_chain(logical, scope),

            // A lambda is valid only as a higher-order function argument.
            // Those callers bind its parameters before analyzing the body.
            ast::Expr::Lambda(lambda) => Err(AnalyzeError::unsupported_expression(
                "lambda expressions are only allowed inside higher-order function calls",
                lambda.span,
            )),

            ast::Expr::Unary(unary) if matches!(unary.operator, ast::UnaryOperator::Not) => {
                if let ast::Expr::Exists(exists) = unary.expression.as_ref() {
                    return self.analyze_exists(exists, true, scope);
                }
                let operand = self.analyze_expr(&unary.expression, scope)?;
                self.analyze_boolean_not(operand, unary.span)
            }

            // Unary plus preserves the original producer and exact value type.
            ast::Expr::Unary(unary) if matches!(unary.operator, ast::UnaryOperator::Plus) => {
                let inner_typed = self.analyze_expr(&unary.expression, scope)?;
                let (_, mut operands) =
                    self.type_value_node(NodeShape::UnaryPlus, vec![inner_typed], unary.span)?;
                Ok(operands.pop().expect("one unary plus operand"))
            }

            // Unary minus
            ast::Expr::Unary(unary) if matches!(unary.operator, ast::UnaryOperator::Minus) => {
                let operand = self.analyze_expr(&unary.expression, scope)?;
                let operator = novarocks_scalar_types::OperatorFunction::Negation;
                let mut bound = self.type_scalar_call(
                    NodeShape::Operator(operator),
                    vec![operand],
                    unary.span,
                )?;
                Ok(crate::common::negation::typed_call(
                    bound.binding,
                    bound.args.pop().expect("one negation operand"),
                ))
            }

            ast::Expr::Predicated(node) => self.analyze_predicated(node, scope),
            ast::Expr::InList(list) => Err(AnalyzeError::unsupported_expression(
                "IN lists are only supported as an IN predicate value list",
                list.span,
            )),

            ast::Expr::Cast(cast) => {
                use novarocks_scalar_types::TrinoCastMode;
                let source = self.analyze_expr(&cast.expression, scope)?;
                let target =
                    super::helpers::sql_type_to_value_type(&cast.data_type, true, self.control)?;
                let mode = if cast.safe {
                    TrinoCastMode::Try
                } else {
                    TrinoCastMode::Explicit
                };
                self.cast_with_trino_mode(source, target, mode, cast.span)
            }

            // CASE WHEN
            ast::Expr::SearchedCase(case) => self.analyze_searched_case(
                &case.when_clauses,
                case.default_value.as_ref(),
                scope,
                case.span,
            ),
            ast::Expr::SimpleCase(case) => self.analyze_case(
                Some(&case.operand),
                &case.when_clauses,
                case.default_value.as_ref(),
                scope,
                case.span,
            ),

            // Function call
            ast::Expr::FunctionCall(func) => self.analyze_function(func, scope),

            ast::Expr::Dereference(node) => {
                let mut interior_source = false;
                let chain = ast::identifier_chain_observed(expr, |occurrence| {
                    self.check_control()?;
                    if !std::ptr::eq(occurrence, expr)
                        && self
                            .materialized_values
                            .is_some_and(|source| source.constant_at(occurrence).is_some())
                    {
                        interior_source = true;
                    }
                    Ok::<(), AnalyzeError>(())
                })?;
                if let Some(chain) = chain.filter(|_| !interior_source) {
                    let mut parts = Vec::new();
                    parts.try_reserve_exact(chain.len()).map_err(|_| {
                        AnalyzeError::control(
                            novarocks_scalar_types::CompileControlError::ResourceExhausted,
                        )
                    })?;
                    for ident in chain.iter_rev() {
                        self.check_control()?;
                        parts.push(ident);
                    }
                    for index in 0..parts.len() / 2 {
                        self.check_control()?;
                        let other = parts.len() - 1 - index;
                        parts.swap(index, other);
                    }
                    return self.analyze_compound_identifier(&parts, scope);
                }
                let Some(field) = &node.field else {
                    return Err(AnalyzeError::unsupported_expression(
                        "label-only dereference expressions are not supported",
                        node.span,
                    ));
                };
                let base = self.analyze_expr(&node.base, scope)?;
                self.analyze_struct_field_access(base, field.value.clone(), field.span)
            }
            ast::Expr::Subscript(node) => {
                let base = self.analyze_expr(&node.base, scope)?;
                self.analyze_subscript(base, &node.index, scope, node.span)
            }
            ast::Expr::Exists(exists) => self.analyze_exists(exists, false, scope),
            ast::Expr::Unique(node) => Err(AnalyzeError::unsupported_expression(
                "UNIQUE subquery predicates are not supported",
                node.span,
            )),

            ast::Expr::Subquery(subquery) => self.bind_subquery(
                &subquery.query,
                scope,
                SubqueryKind::Scalar,
                None,
                subquery.span,
            ),
            other => Err(AnalyzeError::unsupported_expression(
                format!(
                    "unsupported expression: {}",
                    expression_for_diagnostic(other)
                ),
                other.span(),
            )),
        }
    }

    fn analyze_subscript(
        &self,
        base: TypedExpr,
        index: &ast::Expr,
        scope: &AnalyzerScope,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        if let DataType::Struct(fields) = base.value_type.data_type() {
            let ast::Expr::Literal(ast::Literal {
                kind: ast::LiteralKind::Long { parsed_value, .. },
                ..
            }) = index
            else {
                return Err(AnalyzeError::expression_not_constant(
                    "Subscript expression on ROW requires a constant index",
                    index.span(),
                ));
            };
            let position = i32::try_from(*parsed_value).map_err(|_| {
                AnalyzeError::type_mismatch(
                    "Subscript expression on ROW requires an INTEGER index, found BIGINT",
                    index.span(),
                )
            })?;
            let ordinal = usize::try_from(i64::from(position) - 1)
                .ok()
                .filter(|ordinal| *ordinal < fields.len())
                .ok_or_else(|| {
                    AnalyzeError::invalid_function_argument(
                        format!(
                            "ROW subscript index {position} is outside 1..={}",
                            fields.len()
                        ),
                        index.span(),
                    )
                })?;
            return self.bind_row_field(base, ordinal, span);
        }
        let index_typed = self.analyze_expr(index, scope)?;
        let output_type = match &base.value_type.data_type() {
            kind if matches!(kind, DataType::List(_))
                || base.value_type.logical_type()
                    == novarocks_scalar_types::ValueLogicalType::Variant =>
            {
                let operator = if matches!(kind, DataType::List(_)) {
                    novarocks_scalar_types::OperatorFunction::ArraySubscript
                } else {
                    novarocks_scalar_types::OperatorFunction::VariantSubscript
                };
                let bound = self.type_scalar_call(
                    NodeShape::ArrayOrVariantSubscript,
                    vec![base, index_typed],
                    span,
                )?;
                let value_type = bound.value_type().clone();
                return Ok(TypedExpr {
                    kind: ExprKind::FunctionCall {
                        name: operator.catalog_name().into(),
                        volatility: bound.binding.semantics.volatility,
                        args: bound.args.into(),
                        distinct: false,
                        binding: bound.binding,
                    },
                    value_type,
                });
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(AnalyzeError::invalid_argument(
                        "map subscript expects STRUCT map entries",
                        span,
                    ));
                };
                if fields.len() != 2 {
                    return Err(AnalyzeError::invalid_argument(
                        "map subscript expects key/value entries",
                        span,
                    ));
                }
                fields[1].data_type().clone()
            }

            other => {
                return Err(AnalyzeError::invalid_argument(
                    format!(
                        "subscript access expects ARRAY, MAP, or STRUCT input, got {:?}",
                        other
                    ),
                    span,
                ));
            }
        };
        let name = "__map_subscript";
        let bound =
            self.type_scalar_call(NodeShape::MapSubscript, vec![base, index_typed], span)?;
        let value_type = bound.value_type().clone();
        debug_assert_eq!(value_type.data_type(), &output_type);
        Ok(TypedExpr {
            kind: ExprKind::FunctionCall {
                name: name.into(),
                volatility: bound.binding.semantics.volatility,
                args: bound.args.into(),
                distinct: false,
                binding: bound.binding,
            },
            value_type,
        })
    }

    pub(super) fn scalar_subquery_result(
        &self,
        query: &crate::analysis::ResolvedQuery,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let mut names = Vec::new();
        let mut values = Vec::new();
        for field in query
            .output_columns
            .iter()
            .filter(|field| !field.is_internal)
        {
            self.check_control()?;
            names.push(field.field_name.as_deref());
            values.push(TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: field.column_id,
                    qualifier: None,
                    column: field.name.clone(),
                },
                value_type: super::helpers::with_nullability(field.value_type.clone(), true),
            });
        }
        match values.len() {
            0 => Err(AnalyzeError::invalid_query_shape(
                "scalar subquery has no output column",
                span,
            )),
            1 => Ok(values.remove(0)),
            _ => self.bind_syntax_scalar("row", NodeShape::SubqueryRow(&names), values, span),
        }
    }

    fn analyze_compound_identifier(
        &self,
        parts: &[&ast::Ident],
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        // A compound identifier `a.b.c.d...` can mean several different things
        // depending on schema and aliases. Try them in order of specificity:
        //
        //   1. `qual.col` (+ optional `.field.field…` struct chain) — the most
        //      common form. The qualifier may be a table name, a FROM-clause
        //      alias, or a CTE alias.
        //   2. `db.tbl.col` (+ optional struct chain) — fully qualified
        //      reference where the database prefix is ignored for resolution
        //      because the analyzer has already attached the column to a
        //      specific table.
        //   3. `col.field.field…` — implicit qualifier, the leading identifier
        //      *is* the column and the rest walk into a STRUCT.
        //
        let base_name = &parts[0].value;
        let build_column_ref =
            |column_id, value_type, qualifier: Option<String>, column: &str| TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id,
                    qualifier,
                    column: column.to_lowercase(),
                },
                value_type,
            };

        // Form 1: parts[0] is a qualifier, parts[1] is a column, parts[2..] are
        // struct subfields. Supports `t.col`, `t.col.field`, `t.col.f1.f2`, …
        if parts.len() >= 2 {
            let qualifier = &parts[0].value;
            let col_name = &parts[1].value;
            scope.check_name_collision(Some(qualifier), col_name, parts[1].span)?;
            if let Ok((column_id, value_type)) = scope.resolve_value_type(Some(qualifier), col_name)
            {
                self.factory
                    .borrow_mut()
                    .access
                    .reference(column_id, parts[1].span);
                let mut current = build_column_ref(
                    column_id,
                    value_type,
                    Some(qualifier.to_lowercase()),
                    col_name,
                );
                for field in &parts[2..] {
                    current =
                        self.analyze_struct_field_access(current, field.value.clone(), field.span)?;
                }
                return Ok(current);
            }
        }

        // Form 2: `db.tbl.col[.field…]`. Drop the database prefix and resolve
        // the remaining `tbl.col[.field…]` as form 1.
        if parts.len() >= 3 {
            let qualifier = &parts[1].value;
            let col_name = &parts[2].value;
            scope.check_name_collision(Some(qualifier), col_name, parts[2].span)?;
            if let Ok((column_id, value_type)) = scope.resolve_value_type(Some(qualifier), col_name)
            {
                self.factory
                    .borrow_mut()
                    .access
                    .reference(column_id, parts[2].span);
                let mut current = build_column_ref(
                    column_id,
                    value_type,
                    Some(qualifier.to_lowercase()),
                    col_name,
                );
                for field in &parts[3..] {
                    current =
                        self.analyze_struct_field_access(current, field.value.clone(), field.span)?;
                }
                return Ok(current);
            }
        }

        // Form 3: leading identifier is the column itself, the rest walk a
        // STRUCT. Falls back to producing a `Column 'X' cannot be resolved`
        // error from `scope.resolve` if even this fails.
        let mut current = if let Some(parameter) = scope.lambda_parameter(base_name) {
            parameter
        } else {
            scope.check_name_collision(None, base_name, parts[0].span)?;
            let (column_id, value_type) = scope
                .resolve_value_type(None, base_name)
                .map_err(|message| AnalyzeError::unknown_column(message, parts[0].span))?;
            self.factory
                .borrow_mut()
                .access
                .reference(column_id, parts[0].span);
            build_column_ref(column_id, value_type, None, base_name)
        };
        for field in &parts[1..] {
            current = self.analyze_struct_field_access(current, field.value.clone(), field.span)?;
        }
        Ok(current)
    }

    fn analyze_struct_field_access(
        &self,
        base: TypedExpr,
        field_name: String,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        use novarocks_expression::typing::{RowFieldResolution, resolve_row_field_name};

        let ordinal =
            match resolve_row_field_name(&base.value_type, &field_name, || self.check_control())? {
                RowFieldResolution::Found(ordinal) => ordinal,
                RowFieldResolution::NotRow => {
                    return Err(AnalyzeError::type_mismatch(
                        "Field access requires a ROW value",
                        span,
                    ));
                }
                RowFieldResolution::Missing => {
                    return Err(AnalyzeError::unknown_column(
                        format!("Cannot resolve row field: {field_name}"),
                        span,
                    ));
                }
                RowFieldResolution::Ambiguous => {
                    return Err(AnalyzeError::ambiguous_name(
                        format!("Ambiguous row field reference: {field_name}"),
                        span,
                    ));
                }
            };
        self.bind_row_field(base, ordinal, span)
    }

    pub(super) fn bind_row_field(
        &self,
        base: TypedExpr,
        ordinal: usize,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let ordinal = i32::try_from(ordinal)
            .map_err(|_| AnalyzeError::internal("ROW field ordinal exceeds INTEGER"))?;
        let ordinal = TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(i64::from(ordinal))),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
        };
        let bound = self.type_scalar_call(NodeShape::RowField, vec![base, ordinal], span)?;
        let value_type = bound.value_type().clone();
        Ok(TypedExpr {
            kind: ExprKind::FunctionCall {
                name: "__row_field".into(),
                args: bound.args.into(),
                distinct: false,
                volatility: bound.binding.semantics.volatility,
                binding: bound.binding,
            },
            value_type,
        })
    }

    fn analyze_array_literal(
        &self,
        array: &ast::ArrayExpr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let mut args = Vec::with_capacity(array.values.len());
        let mut common = novarocks_scalar_types::FunctionValueType::new(DataType::Null, true);
        for item in &array.values {
            let value = self.analyze_expr(item, scope)?;
            common = self.require_common_trino_type(&common, &value.value_type, item.span())?;
            args.push(value);
        }
        let args = args
            .into_iter()
            .map(|source| {
                // The array owner materializes unknown elements in their exact
                // selected layout, including a NULL nested list beside [NULL].
                if source.value_type.data_type() == &DataType::Null {
                    return Ok(source);
                }
                self.coerce_common_value(source, &common, array.span)
            })
            .collect::<Result<Vec<_>, _>>()?;
        resolved_scalar_call_at(
            &self.binding_finalizer(),
            "__array_literal",
            args,
            array.span,
            self.constant_policy,
        )
    }

    fn analyze_predicated(
        &self,
        node: &ast::PredicatedExpr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        if let Some(reason) = unsupported_predicate_reason(node) {
            return Err(AnalyzeError::unsupported_expression(reason, node.span));
        }
        let typed = self.analyze_expr(&node.value, scope)?;
        self.bind_predicate(&node.value, typed, &node.predicate, node.span, scope)
    }

    fn bind_predicate(
        &self,
        value: &ast::Expr,
        typed: TypedExpr,
        predicate: &ast::Predicate,
        span: Span,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        match predicate {
            ast::Predicate::Comparison(predicate) => self.comparison_with_value(
                value,
                typed,
                novarocks_expression::typing::syntax_comparison(predicate.operator),
                &predicate.right,
                scope,
            ),
            ast::Predicate::DistinctFrom(predicate) => self.comparison_with_value(
                value,
                typed,
                novarocks_expression::typing::syntax_distinct_from(predicate.negated),
                &predicate.right,
                scope,
            ),
            ast::Predicate::IsNull(predicate) => {
                let inner = typed;
                let (value_type, mut children) =
                    self.type_value_node(NodeShape::IsNull, vec![inner], span)?;
                Ok(TypedExpr {
                    kind: ExprKind::IsNull {
                        expr: novarocks_sql_parser::ast::AstBox::new(
                            children.pop().expect("IS NULL has one child"),
                        ),
                        negated: predicate.negated,
                    },
                    value_type,
                })
            }
            ast::Predicate::BooleanTest(predicate) => {
                let inner = self.require_boolean(
                    typed,
                    value.span(),
                    "Boolean test operand must be BOOLEAN",
                )?;
                let value_type =
                    novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false);
                match predicate.truth_value {
                    ast::TruthValue::Unknown => Ok(TypedExpr {
                        value_type,
                        kind: ExprKind::IsNull {
                            expr: novarocks_sql_parser::ast::AstBox::new(inner),
                            negated: predicate.negated,
                        },
                    }),
                    ast::TruthValue::True | ast::TruthValue::False => {
                        let literal = TypedExpr {
                            kind: ExprKind::Literal(LiteralValue::Bool(
                                predicate.truth_value == ast::TruthValue::True,
                            )),
                            value_type: value_type.clone(),
                        };
                        let equality = self.analyze_binary_operator(
                            novarocks_scalar_types::OperatorFunction::Identical,
                            inner,
                            literal,
                            span,
                        )?;
                        if !predicate.negated {
                            return Ok(equality);
                        }
                        self.analyze_boolean_not(equality, span)
                    }
                }
            }
            ast::Predicate::Between(predicate) => {
                self.analyze_between_predicate(typed, predicate, span, scope)
            }
            ast::Predicate::Like(predicate) => {
                self.analyze_like_predicate(value, typed, predicate, scope)
            }
            ast::Predicate::In(predicate) => match &predicate.value_list {
                ast::Expr::InList(list) => self.analyze_in_list_predicate(
                    typed,
                    &list.values,
                    predicate.negated,
                    span,
                    scope,
                ),
                ast::Expr::Subquery(subquery) => self.bind_subquery(
                    &subquery.query,
                    scope,
                    SubqueryKind::InSubquery {
                        negated: predicate.negated,
                    },
                    Some((value, typed)),
                    span,
                ),
                _ => unreachable!("the IN profile is checked before child analysis"),
            },
            ast::Predicate::QuantifiedComparison(predicate) => {
                self.analyze_quantified(value, typed, predicate, scope, span)
            }
            ast::Predicate::Overlaps(_) | ast::Predicate::Match(_) => {
                unreachable!("unsupported predicate profiles are rejected before child analysis")
            }
        }
    }
    fn analyze_in_list_predicate(
        &self,
        mut expr_typed: TypedExpr,
        values: &[ast::Expr],
        negated: bool,
        span: Span,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let mut list_typed = Vec::with_capacity(values.len());
        for item in values {
            let item_typed = self.analyze_expr(item, scope)?;
            check_comparison_domains(&expr_typed.value_type, &item_typed.value_type, "IN", span)?;
            list_typed.push(item_typed);
        }
        for item in &list_typed {
            if incompatible_complex_compare(
                expr_typed.value_type.data_type(),
                item.value_type.data_type(),
            )
            .is_some()
            {
                return Err(AnalyzeError::type_mismatch(
                    in_predicate_type_error(
                        expr_typed.value_type.data_type(),
                        item.value_type.data_type(),
                    ),
                    span,
                ));
            }
        }
        let mut common_type = expr_typed.value_type.clone();
        for item in &list_typed {
            self.check_control()?;
            common_type = self.require_common_trino_type(&common_type, &item.value_type, span)?;
        }
        expr_typed = self.coerce_common_value(expr_typed, &common_type, span)?;
        let mut coerced_list = Vec::with_capacity(list_typed.len());
        for item in list_typed {
            self.check_control()?;
            coerced_list.push(self.coerce_common_value(item, &common_type, span)?);
        }
        let mut operands = Vec::with_capacity(coerced_list.len() + 1);
        operands.push(expr_typed);
        operands.extend(coerced_list);
        let call = self.type_scalar_call(NodeShape::InList, operands, span)?;
        let positive = crate::common::binary_operator::typed_call(call.binding, call.args);
        if negated {
            self.analyze_boolean_not(positive, span)
        } else {
            Ok(positive)
        }
    }
    fn bind_simple_case_match(
        &self,
        operand: &TypedExpr,
        label: &TypedExpr,
        span: Span,
    ) -> Result<(), AnalyzeError> {
        use novarocks_functions::{
            FunctionArgument, FunctionArgumentType, FunctionBindingRequest, FunctionResultType,
        };
        use novarocks_scalar_types::OperatorFunction;

        // The CASE controller materializes its subject and the label before
        // matching. The selected comparison sees those original typed values.
        let arguments = [operand, label].map(|expression| FunctionArgument::Value {
            value_type: expression.value_type.clone(),
            constant: None,
        });
        let binding = self
            .function_catalog
            .resolve_scalar_operator_binding(
                OperatorFunction::Equal,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                self.control,
            )
            .map_err(|error| super::expression_typing::analyze_typing_error(error.into(), span))?;
        let [
            FunctionArgumentType::Value(left),
            FunctionArgumentType::Value(right),
        ] = &binding.selected.argument_types[..]
        else {
            return Err(AnalyzeError::internal(
                "simple CASE equality changed its value arity",
            ));
        };
        if binding.selected_comparison() != Some(OperatorFunction::Equal)
            || left != &operand.value_type
            || right != &label.value_type
            || !matches!(&binding.selected.result_type, FunctionResultType::Scalar(result)
                if result.data_type() == &DataType::Boolean)
        {
            return Err(AnalyzeError::type_mismatch(
                "simple CASE comparison differs from its original typed operands",
                span,
            ));
        }
        Ok(())
    }

    fn analyze_between_predicate(
        &self,
        expr_typed: TypedExpr,
        predicate: &ast::BetweenPredicate,
        span: Span,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let low_typed = self.analyze_expr(&predicate.min, scope)?;
        let high_typed = self.analyze_expr(&predicate.max, scope)?;
        for (left, right) in [
            (&expr_typed, &low_typed),
            (&expr_typed, &high_typed),
            (&low_typed, &high_typed),
        ] {
            check_comparison_domains(&left.value_type, &right.value_type, "BETWEEN", span)?;
        }
        let common =
            self.require_common_trino_type(&expr_typed.value_type, &low_typed.value_type, span)?;
        let common = self.require_common_trino_type(&common, &high_typed.value_type, span)?;
        self.require_orderable_comparison(&common, span)?;
        let cast = |operand: TypedExpr| self.coerce_common_value(operand, &common, span);
        let mut shared = Vec::new();
        let probe = self.share_operand(cast(expr_typed)?, &mut shared)?;
        let mut low = cast(low_typed)?;
        let mut high = cast(high_typed)?;
        let symmetric = predicate.symmetry == Some(ast::BetweenSymmetry::Symmetric);
        if symmetric {
            low = self.share_operand(low, &mut shared)?;
            high = self.share_operand(high, &mut shared)?;
        }
        let within = |low: (&TypedExpr, Span), high: (&TypedExpr, Span)| {
            let compare = novarocks_scalar_types::OperatorFunction::LessThanOrEqual;
            let left =
                self.analyze_binary_operator(compare, low.0.clone(), probe.clone(), low.1)?;
            let right =
                self.analyze_binary_operator(compare, probe.clone(), high.0.clone(), high.1)?;
            Ok::<_, AnalyzeError>(boolean_connective(
                left,
                crate::common::BooleanOp::ExpandedConjunction,
                right,
            ))
        };
        let low = (&low, predicate.min.span());
        let high = (&high, predicate.max.span());
        let mut result = within(low, high)?;
        if symmetric {
            // The bounds may come in either order. LEAST and GREATEST cannot
            // choose it, because they return NULL when one bound is NULL.
            let reversed = within(high, low)?;
            result = boolean_connective(result, crate::common::BooleanOp::Or, reversed);
        }
        for (binding, initializer) in shared.into_iter().rev() {
            result = TypedExpr {
                value_type: result.value_type.clone(),
                kind: ExprKind::Let {
                    binding,
                    initializer: novarocks_sql_parser::ast::AstBox::new(initializer),
                    body: novarocks_sql_parser::ast::AstBox::new(result),
                },
            };
        }
        if predicate.negated {
            self.analyze_boolean_not(result, span)
        } else {
            Ok(result)
        }
    }

    /// Returns a form of the operand that several comparisons can read while
    /// the operand is still computed once. The caller binds what is added to
    /// `shared` around those comparisons, in the same order.
    fn share_operand(
        &self,
        operand: TypedExpr,
        shared: &mut Vec<(crate::analysis::LocalBindingId, TypedExpr)>,
    ) -> Result<TypedExpr, AnalyzeError> {
        if matches!(
            operand.kind,
            ExprKind::ColumnRef { .. } | ExprKind::Literal(_) | ExprKind::Constant(_)
        ) {
            return Ok(operand);
        }
        let binding = self
            .factory
            .borrow_mut()
            .create_local_binding()
            .ok_or_else(|| AnalyzeError::internal("lexical binding identities exhausted"))?;
        let reference = TypedExpr {
            kind: ExprKind::LocalValue(binding),
            value_type: operand.value_type.clone(),
        };
        shared.push((binding, operand));
        Ok(reference)
    }

    fn analyze_like_predicate(
        &self,
        value: &ast::Expr,
        typed: TypedExpr,
        predicate: &ast::LikePredicate,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        use novarocks_scalar_types::{
            CharacterKind, FunctionValueType, ValueKind, ValueLogicalType,
        };

        let operand = |syntax: &ast::Expr, expr: TypedExpr| {
            if is_strict_null_value_type(&expr.value_type) {
                self.cast_to_value_type(
                    expr,
                    FunctionValueType::new(DataType::Utf8View, true),
                    syntax.span(),
                )
            } else if expr.value_type.logical_type() == ValueLogicalType::Physical
                && matches!(
                    expr.value_type.data_type(),
                    DataType::Utf8 | DataType::Utf8View
                )
            {
                Ok(expr)
            } else {
                Err(AnalyzeError::type_mismatch(
                    "LIKE operands must be character strings",
                    syntax.span(),
                ))
            }
        };
        let mut expr_typed = operand(value, typed)?;
        let varchar = FunctionValueType::new(DataType::Utf8View, false);
        if let ValueKind::BoundedCharacter(character) = expr_typed.value_type.value_type().kind()
            && character.kind() == CharacterKind::Char
        {
            // LIKE matches the CHAR value with spaces up to its declared width.
            let width = TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Int(i64::from(character.length()))),
                value_type: FunctionValueType::new(DataType::Int64, false),
            };
            let space = TypedExpr {
                kind: ExprKind::Literal(LiteralValue::String(" ".to_owned())),
                value_type: varchar.clone(),
            };
            let text = self.coerce_common_value(expr_typed, &varchar, value.span())?;
            expr_typed = resolved_scalar_call_at(
                &self.binding_finalizer(),
                "rpad",
                vec![text, width, space],
                value.span(),
                self.constant_policy,
            )?;
        }
        let pattern_typed = operand(
            &predicate.pattern,
            self.analyze_expr(&predicate.pattern, scope)?,
        )?;
        let mut args = vec![
            self.coerce_common_value(expr_typed, &varchar, value.span())?,
            self.coerce_common_value(pattern_typed, &varchar, predicate.pattern.span())?,
        ];
        if let Some(escape) = &predicate.escape {
            args.push(self.coerce_common_value(
                operand(escape, self.analyze_expr(escape, scope)?)?,
                &varchar,
                escape.span(),
            )?);
        }
        let operator = novarocks_scalar_types::OperatorFunction::Like;
        let call = self.type_scalar_call(NodeShape::Operator(operator), args, predicate.span)?;
        let positive = crate::common::binary_operator::typed_call(call.binding, call.args);
        if predicate.negated {
            self.analyze_boolean_not(positive, predicate.span)
        } else {
            Ok(positive)
        }
    }

    pub(super) fn analyze_boolean_not(
        &self,
        operand: TypedExpr,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let operator = novarocks_scalar_types::OperatorFunction::BooleanNot;
        let call = self.type_scalar_call(NodeShape::Operator(operator), vec![operand], span)?;
        Ok(crate::common::binary_operator::typed_call(
            call.binding,
            call.args,
        ))
    }

    fn analyze_quantified(
        &self,
        syntax: &ast::Expr,
        value: TypedExpr,
        predicate: &ast::QuantifiedComparisonPredicate,
        scope: &AnalyzerScope,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let ast::Expr::Subquery(query) = &predicate.subquery else {
            return Err(AnalyzeError::unsupported_expression(
                "Expected subquery in quantified comparison",
                span,
            ));
        };
        self.bind_subquery(
            &query.query,
            scope,
            SubqueryKind::Quantified {
                operator: predicate.operator,
                quantifier: predicate.quantifier,
            },
            Some((syntax, value)),
            span,
        )
    }

    pub(super) fn analyze_comparison_predicate(
        &self,
        left: &ast::Expr,
        operator: novarocks_scalar_types::OperatorFunction,
        right: &ast::Expr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        self.comparison_with_value(
            left,
            self.analyze_expr(left, scope)?,
            operator,
            right,
            scope,
        )
    }

    fn comparison_with_value(
        &self,
        left: &ast::Expr,
        left_typed: TypedExpr,
        operator: novarocks_scalar_types::OperatorFunction,
        right: &ast::Expr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let bind = |left_operand, right_operand| {
            let call = self.type_scalar_call_at_arguments(
                NodeShape::Operator(operator),
                vec![left_operand, right_operand],
                &[left, right],
                left.span(),
            )?;
            Ok(crate::common::binary_operator::typed_call(
                call.binding,
                call.args,
            ))
        };
        let op = crate::common::binary_operator::comparison_op(operator);
        let right_typed = self.analyze_expr(right, scope)?;
        let op_sym = match op {
            BinOp::Eq => "=",
            BinOp::Ne => "!=",
            BinOp::Lt => "<",
            BinOp::Le => "<=",
            BinOp::Gt => ">",
            BinOp::Ge => ">=",
            BinOp::EqForNull => "<=>",
            _ => unreachable!(),
        };
        check_comparison_domains(
            &left_typed.value_type,
            &right_typed.value_type,
            op_sym,
            left.span(),
        )?;
        let has_temporal = left_typed.value_type.value_type().temporal().is_some()
            || right_typed.value_type.value_type().temporal().is_some();
        if matches!(op, BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge)
            && !has_temporal
            && [&left_typed, &right_typed]
                .iter()
                .any(|arg| data_type_is_complex(arg.value_type.data_type()))
        {
            let common = self.require_common_trino_type(
                &left_typed.value_type,
                &right_typed.value_type,
                left.span(),
            )?;
            self.require_orderable_comparison(&common, left.span())?;
            return bind(
                self.coerce_common_value(left_typed, &common, left.span())?,
                self.coerce_common_value(right_typed, &common, right.span())?,
            );
        }
        // Reject comparisons between complex types whose element /
        // entry / field layouts are fundamentally incompatible.
        // Cases like `array<int> = [map{...}, null]` would otherwise
        // fall through to a runtime CAST that produces a confusing
        // error; surface a clear analyzer-level message instead.
        if !has_temporal
            && let Some(reason) = incompatible_complex_compare(
                left_typed.value_type.data_type(),
                right_typed.value_type.data_type(),
            )
        {
            return Err(AnalyzeError::type_mismatch(
                format!(
                    "comparison operator `{op_sym}` does not support binary predicate operation between {reason}"
                ),
                left.span(),
            ));
        }
        use crate::common::binary_operator::contains_internal_wide_type;
        if [&left_typed, &right_typed]
            .into_iter()
            .any(|operand| contains_internal_wide_type(operand.value_type.value_type()))
        {
            let common = self.require_common_trino_type(
                &left_typed.value_type,
                &right_typed.value_type,
                left.span(),
            )?;
            return bind(
                self.coerce_common_value(left_typed, &common, left.span())?,
                self.coerce_common_value(right_typed, &common, right.span())?,
            );
        }
        bind(left_typed, right_typed)
    }

    pub(super) fn analyze_binary_operator(
        &self,
        operator: novarocks_scalar_types::OperatorFunction,
        left: TypedExpr,
        right: TypedExpr,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let call = self.type_scalar_call(NodeShape::Operator(operator), vec![left, right], span)?;
        Ok(crate::common::binary_operator::typed_call(
            call.binding,
            call.args,
        ))
    }

    fn require_orderable_comparison(
        &self,
        ty: &novarocks_scalar_types::FunctionValueType,
        span: Span,
    ) -> Result<(), AnalyzeError> {
        if data_type_is_complex(ty.data_type())
            && !novarocks_scalar_types::is_orderable_observed(ty.value_type(), |_| {
                self.check_control()
            })?
        {
            return Err(AnalyzeError::type_mismatch(
                "Comparison operands are not orderable",
                span,
            ));
        }
        Ok(())
    }

    /// Analyze original logical terms in source order, then balance only the
    /// typed IR. Each term keeps its actual materialized-source identity.
    fn analyze_boolean_chain(
        &self,
        logical: &ast::LogicalExpr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        if logical.terms.len() < 2 {
            return Err(AnalyzeError::unsupported_expression(
                "a logical expression requires at least two terms",
                logical.span,
            ));
        }
        let mut analyzed = Vec::with_capacity(logical.terms.len());
        for term in &logical.terms {
            analyzed.push(self.analyze_expr(term, scope)?);
        }
        let (bin_op, shape) = match logical.operator {
            ast::LogicalOperator::And => (crate::common::BooleanOp::And, NodeShape::And),
            ast::LogicalOperator::Or => (crate::common::BooleanOp::Or, NodeShape::Or),
        };
        let (result_type, mut analyzed) = self.type_value_node(shape, analyzed, logical.span)?;
        while analyzed.len() > 1 {
            let mut next_level = Vec::with_capacity(analyzed.len().div_ceil(2));
            let mut operands = analyzed.into_iter();
            while let Some(left) = operands.next() {
                if let Some(right) = operands.next() {
                    let nullable = left.value_type.nullable() || right.value_type.nullable();
                    next_level.push(TypedExpr {
                        kind: ExprKind::BooleanConnective {
                            left: novarocks_sql_parser::ast::AstBox::new(left),
                            op: bin_op,
                            right: novarocks_sql_parser::ast::AstBox::new(right),
                        },
                        value_type: novarocks_scalar_types::FunctionValueType::new(
                            DataType::Boolean,
                            nullable,
                        ),
                    });
                } else {
                    next_level.push(left);
                }
            }
            analyzed = next_level;
        }
        let mut result = analyzed
            .pop()
            .expect("a validated logical expression has terms");
        result.value_type = result_type;
        Ok(result)
    }

    pub(super) fn require_common_trino_type(
        &self,
        left: &novarocks_scalar_types::FunctionValueType,
        right: &novarocks_scalar_types::FunctionValueType,
        span: Span,
    ) -> Result<novarocks_scalar_types::FunctionValueType, AnalyzeError> {
        super::helpers::assignment_common_value_type(left, right, self.control)
            .map_err(|error| error.at_type_mismatch(span))
    }

    pub(super) fn coerce_common_value(
        &self,
        source: TypedExpr,
        common: &novarocks_scalar_types::FunctionValueType,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let target = super::helpers::with_nullability(common.clone(), source.value_type.nullable());
        if source.value_type == target {
            return Ok(source);
        }
        self.cast_with_trino_mode(
            source,
            target,
            novarocks_scalar_types::TrinoCastMode::Implicit,
            span,
        )
    }

    fn analyze_binary_op(
        &self,
        binary: &ast::BinaryExpr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let left = binary.left.as_ref();
        let op = &binary.operator;
        let right = binary.right.as_ref();
        let left_typed = self.analyze_expr(left, scope)?;
        let right_typed = self.analyze_expr(right, scope)?;

        self.analyze_binary_operator(
            novarocks_expression::typing::syntax_arithmetic(*op),
            left_typed,
            right_typed,
            binary.left_operand_span,
        )
    }

    fn analyze_exists(
        &self,
        exists: &ast::ExistsExpr,
        negated: bool,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        self.check_control()?;
        let ast::Expr::Subquery(subquery) = &exists.subquery else {
            return Err(AnalyzeError::unsupported_expression(
                "EXISTS requires a subquery expression",
                exists.span,
            ));
        };
        self.bind_subquery(
            &subquery.query,
            scope,
            SubqueryKind::Exists { negated },
            None,
            exists.span,
        )
    }

    /// Analyze a CASE expression.
    fn analyze_searched_case(
        &self,
        clauses: &[ast::WhenClause],
        else_result: Option<&ast::Expr>,
        scope: &AnalyzerScope,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let mut children = Vec::new();
        for clause in clauses {
            let ast::WhenMatch::Operand(condition) = &clause.match_value else {
                return Err(AnalyzeError::unsupported_expression(
                    "partial CASE predicates are not supported",
                    clause.span,
                ));
            };
            children.push(self.analyze_expr(condition, scope)?);
            children.push(self.analyze_expr(&clause.result, scope)?);
        }
        if let Some(otherwise) = else_result {
            children.push(self.analyze_expr(otherwise, scope)?);
        }
        self.searched_result(clauses.len(), else_result.is_some(), children, span)
    }

    fn searched_result(
        &self,
        when_count: usize,
        has_else: bool,
        children: Vec<TypedExpr>,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let (value_type, mut children) = self.type_value_node(
            NodeShape::SearchedCase {
                when_count,
                has_else,
            },
            children,
            span,
        )?;
        let else_expr = has_else.then(|| {
            novarocks_sql_parser::ast::AstBox::new(
                children.pop().expect("searched CASE has an ELSE"),
            )
        });
        let mut operands = children.into_iter();
        let when_then = std::iter::from_fn(|| {
            let condition = operands.next()?;
            let value = operands
                .next()
                .expect("searched CASE has a value for every WHEN");
            Some((condition, value))
        })
        .collect::<Vec<_>>();
        Ok(TypedExpr {
            kind: ExprKind::Case {
                ieee_float_equality: false,
                operand: None,
                when_then: when_then.into(),
                else_expr,
            },
            value_type,
        })
    }

    /// Relational probes live outside the CASE expression. A shared subject
    /// is projected by their first consumer. Scalar-only predicates use Let.
    fn extended_case(
        &self,
        syntax: &ast::Expr,
        clauses: &[ast::WhenClause],
        otherwise: Option<&ast::Expr>,
        scope: &AnalyzerScope,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let subject = self.analyze_expr(syntax, scope)?;
        let field = self.hidden_field("__case_operand", subject.value_type.clone());
        let mut children = Vec::new();
        let mut owner = None;
        for clause in clauses {
            let test = match &clause.match_value {
                ast::WhenMatch::Operand(rhs) => self.comparison_with_value(
                    syntax,
                    field.column_ref(),
                    novarocks_scalar_types::OperatorFunction::Equal,
                    rhs,
                    scope,
                )?,
                ast::WhenMatch::Partial(predicate) => {
                    let node = ast::PredicatedExpr {
                        value: syntax.clone(),
                        predicate: predicate.clone(),
                        span: clause.span,
                    };
                    if let Some(reason) = unsupported_predicate_reason(&node) {
                        return Err(AnalyzeError::unsupported_expression(reason, clause.span));
                    }
                    let test = self.bind_predicate(
                        syntax,
                        field.column_ref(),
                        predicate,
                        clause.span,
                        scope,
                    )?;
                    if matches!(predicate, ast::Predicate::QuantifiedComparison(_))
                        || matches!(predicate,ast::Predicate::In(p) if matches!(p.value_list,ast::Expr::Subquery(_)))
                    {
                        owner.get_or_insert(self.collected_subqueries.borrow().len() - 1);
                    }
                    test
                }
            };
            children.push(test);
            children.push(self.analyze_expr(&clause.result, scope)?);
        }
        if let Some(value) = otherwise {
            children.push(self.analyze_expr(value, scope)?);
        }
        let mut body = self.searched_result(clauses.len(), otherwise.is_some(), children, span)?;
        if let Some(index) = owner {
            let mut occurrences = self.collected_subqueries.borrow_mut();
            let SubqueryOperation::Compare(comparison) = &mut occurrences[index].bound.operation
            else {
                return Err(AnalyzeError::internal("missing CASE probe"));
            };
            comparison.shared = Some(AnalyzedProjectItem {
                expr: subject,
                output_column_id: field.column_id,
                output_name: field.name,
            });
            return Ok(body);
        }
        let binding = self
            .factory
            .borrow_mut()
            .create_local_binding()
            .ok_or_else(|| AnalyzeError::internal("lexical binding identities exhausted"))?;
        crate::analysis::walk::rewrite_expression(&mut body, &mut |expr| {
            if matches!(expr.kind,ExprKind::ColumnRef {column_id,..} if column_id==field.column_id)
            {
                expr.kind = ExprKind::LocalValue(binding);
            }
            true
        });
        Ok(TypedExpr {
            value_type: body.value_type.clone(),
            kind: ExprKind::Let {
                binding,
                initializer: ast::AstBox::new(subject),
                body: ast::AstBox::new(body),
            },
        })
    }

    fn analyze_case(
        &self,
        operand: Option<&ast::Expr>,
        clauses: &[ast::WhenClause],
        else_result: Option<&ast::Expr>,
        scope: &AnalyzerScope,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        if let Some(syntax) = operand
            && clauses
                .iter()
                .any(|c| matches!(c.match_value, ast::WhenMatch::Partial(_)))
        {
            return self.extended_case(syntax, clauses, else_result, scope, span);
        }
        let mut operand_typed = match operand {
            Some(e) => Some(Box::new(self.analyze_expr(e, scope)?)),
            None => None,
        };

        let mut when_then = Vec::with_capacity(clauses.len());
        let mut result_type = novarocks_scalar_types::FunctionValueType::new(DataType::Null, true);
        for clause in clauses {
            let ast::WhenMatch::Operand(condition) = &clause.match_value else {
                return Err(AnalyzeError::unsupported_expression(
                    "partial CASE predicates are not supported",
                    clause.span,
                ));
            };
            let when_typed = self.analyze_expr(condition, scope)?;
            let then_typed = self.analyze_expr(&clause.result, scope)?;
            result_type = super::helpers::assignment_common_value_type(
                &result_type,
                &then_typed.value_type,
                self.control,
            )?;
            when_then.push((when_typed, then_typed));
        }

        let else_typed = match else_result {
            Some(e) => {
                let typed = self.analyze_expr(e, scope)?;
                result_type = super::helpers::assignment_common_value_type(
                    &result_type,
                    &typed.value_type,
                    self.control,
                )?;
                Some(Box::new(typed))
            }
            None => None,
        };

        let mut ieee_float_equality = false;
        if let Some(value) = operand_typed.take() {
            let mut common = value.value_type.clone();
            for (label, _) in &when_then {
                self.check_control()?;
                check_comparison_domains(&common, &label.value_type, "=", span)?;
                common = self.require_common_trino_type(&common, &label.value_type, span)?;
            }
            ieee_float_equality = common.logical_type()
                == novarocks_scalar_types::ValueLogicalType::Physical
                && matches!(common.data_type(), DataType::Float32 | DataType::Float64);

            let cast = |input: TypedExpr| {
                if ieee_float_equality
                    && matches!(input.value_type.data_type(), DataType::Decimal128(..))
                {
                    self.coerce_simple_case_float_operand(input, &common, span)
                } else {
                    self.coerce_common_value(input, &common, span)
                }
            };
            let value = Box::new(cast(*value)?);
            let mut coerced_when_then = Vec::with_capacity(when_then.len());
            for (label, result) in when_then {
                self.check_control()?;
                let label = cast(label)?;
                self.bind_simple_case_match(&value, &label, span)?;
                coerced_when_then.push((label, result));
            }
            operand_typed = Some(value);
            when_then = coerced_when_then;
        }

        let when_then: Vec<(TypedExpr, TypedExpr)> = when_then
            .into_iter()
            .map(|(w, t)| Ok((w, self.coerce_common_value(t, &result_type, span)?)))
            .collect::<Result<_, AnalyzeError>>()?;
        let else_typed = else_typed
            .map(|e| {
                self.coerce_common_value(*e, &result_type, span)
                    .map(Box::new)
            })
            .transpose()?;

        Ok(TypedExpr {
            kind: ExprKind::Case {
                ieee_float_equality,
                operand: operand_typed.map(novarocks_sql_parser::ast::AstBox::from_box),
                when_then: (when_then).into(),
                else_expr: else_typed.map(novarocks_sql_parser::ast::AstBox::from_box),
            },
            value_type: super::helpers::with_nullability(result_type, true),
        })
    }

    /// Analyze a function call expression.
    fn analyze_function(
        &self,
        func: &ast::FunctionCall,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let original_arguments = func
            .arguments
            .iter()
            .map(|argument| &argument.value)
            .collect::<Vec<_>>();
        self.analyze_function_with_original_arguments(func, &original_arguments, scope)
    }

    /// Borrow dedicated syntax children into the original function author.
    fn analyze_syntax_function(
        &self,
        call: novarocks_sql_parser::CanonicalCall<'_>,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let novarocks_sql_parser::CanonicalCall {
            name,
            arguments,
            row_fields,
            span,
        } = call;
        if name == "format" {
            return self.analyze_format(&arguments, span, scope);
        }
        if row_fields.is_some() {
            let args = arguments
                .iter()
                .map(|argument| self.analyze_expr(argument, scope))
                .collect::<Result<Vec<_>, _>>()?;
            return self.bind_syntax_scalar(
                "row",
                NodeShape::Row { fields: row_fields },
                args,
                span,
            );
        }
        if name == "$overlay" {
            let args = arguments
                .iter()
                .map(|argument| self.analyze_expr(argument, scope))
                .collect::<Result<Vec<_>, _>>()?;
            let function = novarocks_functions::FunctionId::try_new("builtin.scalar/$overlay/v1")
                .expect("valid overlay function identity");
            return self.bind_syntax_scalar(
                name,
                NodeShape::TrustedCall {
                    function: &function,
                },
                args,
                span,
            );
        }
        self.analyze_function_from_metadata(
            FunctionMetadata {
                original: None,
                span,
                distinct: false,
                order_by: None,
                window: None,
                null_treatment: None,
            },
            Some(name.to_owned()),
            &arguments,
            scope,
        )
    }

    pub(super) fn bind_syntax_scalar(
        &self,
        name: &str,
        shape: NodeShape<'_>,
        args: Vec<TypedExpr>,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let call = self.type_scalar_call(shape, args, span)?;
        Ok(TypedExpr {
            value_type: call.value_type().clone(),
            kind: ExprKind::FunctionCall {
                name: name.to_owned(),
                args: call.args.into(),
                distinct: false,
                volatility: call.binding.semantics.volatility,
                binding: call.binding,
            },
        })
    }

    fn analyze_format(
        &self,
        arguments: &[&ast::Expr],
        span: Span,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        use novarocks_scalar_types::{CharacterKind, ValueKind};
        let varchar = |kind: &ValueKind| {
            matches!(kind, ValueKind::String)
                || matches!(kind, ValueKind::BoundedCharacter(c) if c.kind() == CharacterKind::Varchar)
        };
        // Keep the original syntax occurrences for aggregate and parameter analysis.
        let template = self.analyze_expr(arguments[0], scope)?;
        let values = arguments[1..]
            .iter()
            .map(|arg| self.analyze_expr(arg, scope))
            .collect::<Result<Vec<_>, _>>()?;
        if !self
            .function_catalog
            .recognizes_scalar_name("__format", &[], self.control)
            .map_err(AnalyzeError::function_resolution)?
        {
            return Err(AnalyzeError::unknown_function(
                "Unknown function: format",
                span,
            ));
        }
        let first = template.value_type.value_type().kind();
        if !varchar(first) {
            return Err(AnalyzeError::type_mismatch(
                format!("Type of first argument to format() must be VARCHAR (actual: {first:?})"),
                arguments[0].span(),
            ));
        }
        use novarocks_scalar_types::{
            FunctionValueType, TemporalType, TrinoCastMode, ValueLogicalType,
        };
        // Bind all conversions even for positions the template never uses.
        // The anonymous row keeps each conversion outside the directive loop.
        let values = values
            .into_iter()
            .zip(&arguments[1..])
            .map(|(value, source)| {
                self.check_control()?;
                let span = source.span();
                match value.value_type.value_type().kind() {
                    ValueKind::Scalar(
                        DataType::Null
                        | DataType::Boolean
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Decimal128(..)
                        | DataType::Date32,
                    )
                    | ValueKind::String
                    | ValueKind::BoundedCharacter(_)
                    | ValueKind::Temporal(
                        TemporalType::Time(_)
                        | TemporalType::Timestamp(_)
                        | TemporalType::TimestampWithTimeZone(_),
                    ) => Ok(value),
                    ValueKind::Nominal(ValueLogicalType::Json) => self.bind_syntax_scalar(
                        "json_format",
                        NodeShape::CatalogCall {
                            name: "json_format",
                            expected_result: None,
                        },
                        vec![value],
                        span,
                    ),
                    ValueKind::Temporal(
                        TemporalType::TimeWithTimeZone(_) | TemporalType::Interval(_),
                    )
                    | ValueKind::Nominal(
                        ValueLogicalType::Uuid
                        | ValueLogicalType::IpAddress
                        | ValueLogicalType::Number,
                    ) => self.cast_with_trino_mode(
                        value,
                        FunctionValueType::new(DataType::Utf8View, true),
                        TrinoCastMode::Explicit,
                        span,
                    ),
                    kind => Err(AnalyzeError::unsupported_expression(
                        format!("Type not supported for formatting: {kind:?}"),
                        span,
                    )),
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let row = self.bind_syntax_scalar("row", NodeShape::Row { fields: None }, values, span)?;
        let function = novarocks_functions::FunctionId::try_new("builtin.scalar/__format/v1")
            .expect("valid format function identity");
        self.bind_syntax_scalar(
            "__format",
            NodeShape::TrustedCall {
                function: &function,
            },
            vec![template, row],
            span,
        )
    }

    /// Share the original function admission/binding path while preserving
    /// actual child-expression addresses for materialized constants and writes.
    /// Reserved JSON constructors supply plain call metadata and their original
    /// ordered child references; ordinary calls supply their own argument list.
    pub(super) fn analyze_function_with_original_arguments(
        &self,
        func: &ast::FunctionCall,
        original_arguments: &[&ast::Expr],
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        if let Some(reason) = unsupported_call_facts(func) {
            return Err(AnalyzeError::unsupported_expression(reason, func.span));
        }
        let name = lookup_name(&func.name);
        if scope.inside_lambda()
            && (func.window.is_some()
                || self.is_aggregate_name(&func.name)
                || name
                    .as_deref()
                    .is_some_and(|name| self.function_catalog.contains_window(name)))
        {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::ExpressionNotScalar,
                "Lambda bodies must contain only scalar expressions",
                func.span,
            ));
        }
        let mut call = if let Some(catalog) = self.catalog.iceberg_bucket_catalog(&func.name, None)
        {
            self.factory
                .borrow_mut()
                .access
                .iceberg_bucket(catalog, func.span);
            self.analyze_iceberg_bucket(func, original_arguments, scope)?
        } else {
            self.analyze_function_from_metadata(
                FunctionMetadata {
                    original: Some(func),
                    span: func.span,
                    distinct: func.distinct,
                    order_by: func.order_by.as_ref(),
                    window: func.window.as_ref(),
                    null_treatment: func.null_treatment,
                },
                name,
                original_arguments,
                scope,
            )?
        };
        if let Some(predicate) = &func.filter {
            match &mut call.kind {
                ExprKind::AggregateCall { filter, .. } => {
                    *filter = Some(ast::AstBox::new(
                        self.analyze_aggregate_filter(predicate, scope)?,
                    ));
                }
                _ => {
                    return Err(AnalyzeError::at(
                        AnalyzeErrorKind::FunctionNotAggregate,
                        "FILTER requires an aggregate function",
                        predicate.span(),
                    ));
                }
            }
        }
        self.factory.borrow_mut().access.function_reference(func);
        Ok(call)
    }

    fn analyze_iceberg_bucket(
        &self,
        func: &ast::FunctionCall,
        arguments: &[&ast::Expr],
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        use novarocks_scalar_types::FunctionValueType;
        let mismatch =
            || AnalyzeError::unknown_function("Expected system.bucket(value, integer)", func.span);
        if func.window.is_some()
            || func.distinct
            || func.null_treatment.is_some()
            || func.order_by.is_some()
        {
            return Err(mismatch());
        }
        let [value, buckets] = arguments else {
            return Err(mismatch());
        };
        let mut value = self.analyze_expr(value, scope)?;
        let buckets = self.analyze_expr(buckets, scope)?;
        let integer = FunctionValueType::new(DataType::Int32, true);
        if is_strict_null_value_type(&value.value_type) {
            value = self.coerce_common_value(value, &integer, func.span)?;
        }
        if !matches!(
            buckets.value_type.data_type(),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Null
        ) {
            return Err(mismatch());
        }
        let buckets = self.coerce_common_value(buckets, &integer, func.span)?;
        let function =
            novarocks_functions::FunctionId::try_new("builtin.scalar/__iceberg_bucket/v1")
                .expect("Iceberg bucket function identity");
        self.bind_syntax_scalar(
            "__iceberg_bucket",
            NodeShape::TrustedCall {
                function: &function,
            },
            vec![value, buckets],
            func.span,
        )
    }

    fn analyze_aggregate_filter(
        &self,
        predicate: &ast::Expr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        self.validate_scalar(predicate, ScalarSite::AggregateFilter)?;
        self.analyze_filter_predicate(predicate, scope)
    }

    pub(super) fn validate_scalar(
        &self,
        predicate: &ast::Expr,
        site: ScalarSite,
    ) -> Result<(), AnalyzeError> {
        struct ScalarCheck<'a, 'catalog> {
            site: ScalarSite,
            analyzer: &'a super::AnalyzerContext<'catalog>,
            error: Option<AnalyzeError>,
        }
        impl ast::Visit for ScalarCheck<'_, '_> {
            fn visit_query(&mut self, _: &ast::Query) {}

            #[recursive::recursive]
            fn visit_expr(&mut self, expression: &ast::Expr) {
                if self.error.is_some() {
                    return;
                }
                if let Err(error) = self.analyzer.check_control() {
                    self.error = Some(error);
                    return;
                }
                let non_scalar = match expression {
                    ast::Expr::GroupingOperation(_) | ast::Expr::WindowOperation(_) => true,
                    ast::Expr::FunctionCall(call) => {
                        call.window.is_some() || self.analyzer.is_aggregate_call(call)
                    }
                    _ => false,
                };
                if non_scalar {
                    self.error = Some(AnalyzeError::at(
                        AnalyzeErrorKind::ExpressionNotScalar,
                        self.site.message(),
                        expression.span(),
                    ));
                } else {
                    ast::walk_expr(self, expression);
                }
            }
        }
        let mut check = ScalarCheck {
            site,
            analyzer: self,
            error: None,
        };
        ast::Visit::visit_expr(&mut check, predicate);
        if let Some(error) = check.error {
            return Err(error);
        }
        Ok(())
    }

    fn analyze_filter_predicate(
        &self,
        predicate: &ast::Expr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let typed = self.analyze_expr(predicate, scope)?;
        self.require_boolean(
            typed,
            predicate.span(),
            "Aggregate FILTER predicate must be BOOLEAN",
        )
    }

    fn require_boolean(
        &self,
        value: TypedExpr,
        span: Span,
        message: &str,
    ) -> Result<TypedExpr, AnalyzeError> {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
        if is_strict_null_value_type(&value.value_type) {
            self.cast_to_value_type(value, FunctionValueType::new(DataType::Boolean, true), span)
        } else if value.value_type.logical_type() == ValueLogicalType::Physical
            && value.value_type.data_type() == &DataType::Boolean
        {
            Ok(value)
        } else {
            Err(AnalyzeError::type_mismatch(message, span))
        }
    }

    #[recursive::recursive]
    fn analyze_function_from_metadata(
        &self,
        func: FunctionMetadata<'_>,
        lookup: Option<String>,
        original_arguments: &[&ast::Expr],
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        // The catalogue keeps the constructor of the ROW syntax under this name.
        if lookup.as_deref() == Some("row") {
            return Err(func.unknown_function("row"));
        }
        // Window diagnostics take precedence over argument and overload errors.
        let analyzed_window = match func.window {
            Some(window) => Some((
                window,
                match window {
                    ast::Window::Reference(reference) => self.named_window(&reference.name)?,
                    ast::Window::Specification(spec) => {
                        self.analyze_window_spec(spec, scope, false)?
                    }
                },
            )),
            None => None,
        };
        let Some(lookup) = lookup else {
            // Design: ADR-0348 (docs/adr/ADR-0348-analyze-ordinary-arguments-before-reporting-unknown-functions.md)
            for argument in original_arguments {
                let ordinary = match argument {
                    ast::Expr::Lambda(_) => false,
                    ast::Expr::Identifier(ident) => ident.value != "*",
                    _ => true,
                };
                if ordinary {
                    self.analyze_expr(argument, scope)?;
                }
            }
            return Err(func.unknown_function(""));
        };
        let name = analyzer_aggregate_alias(&lookup)
            .map(str::to_owned)
            .unwrap_or(lookup);
        if name == "map_concat" && original_arguments.len() < 2 {
            return Err(AnalyzeError::invalid_function_argument(
                "There must be two or more concatenation arguments",
                func.span,
            ));
        }

        // Reject a function-local ordering with no arguments.
        if original_arguments.is_empty() && func.order_by.is_some() {
            return Err(AnalyzeError::invalid_query_shape(
                if func.distinct {
                    "Unexpected input 'order', the most similar input is {a legal identifier}."
                        .to_string()
                } else {
                    "Unexpected input '(', the most similar input is {<EOF>, ';'}.".to_string()
                },
                func.span,
            ));
        }
        // Check for DISTINCT
        let is_distinct = func.distinct;

        // `*` is parser syntax inside a function call, not a column.
        // Keep it out of ordinary argument resolution: the empty aggregate
        // argument list is the analyzer representation of COUNT(*).
        let is_count_star = name == "count"
            && matches!(original_arguments, [ast::Expr::Identifier(ident)] if ident.value == "*");

        // Canonical calls borrow the actual original argument occurrences.
        let arg_exprs = original_arguments.to_vec();

        if name == "array_agg" {
            if arg_exprs.is_empty() {
                return Err(AnalyzeError::invalid_argument(
                    "array_agg should have at least one input.",
                    func.span,
                ));
            }
            if arg_exprs.len() != 1 {
                return Err(AnalyzeError::invalid_query_shape(
                    "Unexpected input 'order', the most similar input is {',', ')'}.",
                    func.span,
                ));
            }
        }
        if name == "any_value" && is_distinct {
            return Err(AnalyzeError::invalid_query_shape(
                "Getting syntax error",
                func.span,
            ));
        }
        let effective_arg_exprs = if is_count_star {
            &[]
        } else {
            arg_exprs.as_slice()
        };
        if effective_arg_exprs
            .iter()
            .any(|argument| matches!(argument, ast::Expr::Lambda(_)))
            && !self.function_catalog.contains_window(&name)
            && !is_aggregate_function(self.function_catalog, &name)
        {
            let known_scalar = self
                .function_catalog
                .recognizes_scalar_name(&name, &[], self.control)
                .map_err(AnalyzeError::function_resolution)?;
            if !known_scalar {
                let diagnostic = self.function_catalog.name_diagnostic(&name);
                if diagnostic.is_none() {
                    // Design: ADR-0348 (docs/adr/ADR-0348-analyze-ordinary-arguments-before-reporting-unknown-functions.md)
                    // Ordinary arguments have a scope now. Direct lambdas need a
                    // selected signature before their bodies can be analyzed.
                    if func.is_plain_call() {
                        for arg in effective_arg_exprs {
                            if !matches!(arg, ast::Expr::Lambda(_)) {
                                self.analyze_expr(arg, scope)?;
                            }
                        }
                    }
                    return Err(func.unknown_function(&name));
                }
            }
            let first = effective_arg_exprs
                .iter()
                .position(|expr| matches!(expr, ast::Expr::Lambda(_)))
                .expect("lambda argument");
            let (collection, callbacks) = effective_arg_exprs.split_at(first);
            let lambdas = callbacks
                .iter()
                .map(|expr| match expr {
                    ast::Expr::Lambda(lambda) => Ok(&**lambda),
                    _ => Err(AnalyzeError::unknown_function(
                        format!("No matching signature for function {name}"),
                        func.span,
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let collection = collection
                .iter()
                .map(|arg| self.analyze_expr(arg, scope))
                .collect::<Result<Vec<_>, _>>()?;
            return self.analyze_collection_lambda(func, name, collection, &lambdas, scope);
        }

        let mut args_typed =
            if name == "reduce_agg" && is_aggregate_function(self.function_catalog, &name) {
                let arguments = self.reduce_arguments(effective_arg_exprs, scope, func.span)?;
                if is_distinct {
                    return Err(AnalyzeError::type_mismatch(
                        "DISTINCT requires comparable arguments, but functions are not comparable",
                        func.span,
                    ));
                }
                arguments
            } else {
                effective_arg_exprs
                    .iter()
                    .map(|arg| self.analyze_expr(arg, scope))
                    .collect::<Result<Vec<_>, _>>()?
            };
        let mut arg_types = args_typed
            .iter()
            .map(|arg| arg.value_type.data_type().clone())
            .collect::<Vec<_>>();

        // The named merge has a single nominal input, even for UNKNOWN.
        if name == "merge_set_digest" && arg_types.as_slice() == [DataType::Null] {
            let target = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                DataType::Binary,
                true,
                novarocks_scalar_types::ValueLogicalType::SetDigest,
            )
            .map_err(|error| AnalyzeError::internal(error.to_string()))?;
            let argument = self.coerce_common_value(args_typed.remove(0), &target, func.span)?;
            args_typed.push(argument);
            arg_types[0] = DataType::Binary;
        }

        if is_distinct
            && func.window.is_none()
            && let Some(leaf) = args_typed
                .iter()
                .find_map(|arg| arg.value_type.value_type().non_comparable_leaf())
        {
            return Err(AnalyzeError::type_mismatch(
                format!("DISTINCT requires comparable arguments, but {leaf} is not comparable"),
                func.span,
            ));
        }

        // Trino has several digest families. UNKNOWN cannot choose a merge family.
        if name == "merge" && arg_types.as_slice() == [DataType::Null] {
            return Err(AnalyzeError::ambiguous_function_call(
                novarocks_functions::FunctionBindingError::AmbiguousOverload {
                    arguments: Box::new(["unknown".into()]),
                    candidates: Box::new([]),
                },
                func.span,
            ));
        }

        // DISTINCT compares sort keys with the original SQL arguments.
        // An implicit widening may replace a column reference with a cast.
        let mut distinct_columns = Vec::new();
        if is_distinct
            && func
                .original
                .is_some_and(|call| call.window.is_none() && call.order_by.is_some())
        {
            for arg in &args_typed {
                if let ExprKind::ColumnRef { column_id, .. } = &arg.kind {
                    distinct_columns.push(*column_id);
                }
            }
        }

        if matches!(
            name.as_str(),
            "bitwise_and_agg" | "bitwise_or_agg" | "bitwise_xor_agg"
        ) && let [argument] = args_typed.as_slice()
            && matches!(
                argument.value_type.value_type().kind(),
                novarocks_scalar_types::ValueKind::Scalar(
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Null
                )
            )
        {
            let target = novarocks_scalar_types::FunctionValueType::new(
                DataType::Int64,
                argument.value_type.nullable(),
            );
            let argument = self.coerce_common_value(args_typed.remove(0), &target, func.span)?;
            args_typed.push(argument);
            arg_types[0] = DataType::Int64;
        }

        if let Some(target) = statistical_aggregate_target(&name, &args_typed) {
            let target = novarocks_scalar_types::FunctionValueType::new(target, true);
            args_typed = args_typed
                .into_iter()
                .map(|arg| self.coerce_common_value(arg, &target, func.span))
                .collect::<Result<_, _>>()?;
            arg_types.fill(target.data_type().clone());
        }

        if name == "array_agg"
            && is_distinct
            && func.window.is_none()
            && let Some(semantic_type) = args_typed.first().and_then(|arg| {
                if arg.value_type.logical_type() == novarocks_scalar_types::ValueLogicalType::Json {
                    return None;
                }
                // Metadata output adapters must preserve the composite JSON
                // refusal after the literal's physical call is wrapped.
                if self.json_list_provenance(effective_arg_exprs.first().copied(), arg, scope) {
                    Some("array<json>".to_string())
                } else {
                    json_semantic_group_by_type_name(arg)
                }
            })
        {
            let arg_display = expr_display_name(arg_exprs[0], self.control)?;
            return Err(AnalyzeError::invalid_argument(
                format!(
                    "array_agg(DISTINCT {arg_display}) can't rewrite distinct to group by on ({semantic_type})."
                ),
                func.span,
            ));
        }

        if name == "map_union" && arg_types == [DataType::Null] {
            use arrow::datatypes::Field;
            let entries = DataType::Struct(
                vec![
                    Field::new("key", DataType::Null, false),
                    Field::new("value", DataType::Null, true),
                ]
                .into(),
            );
            let map = DataType::Map(
                std::sync::Arc::new(Field::new("entries", entries, false)),
                false,
            );
            let target = novarocks_scalar_types::FunctionValueType::new(map.clone(), true);
            let argument = self.coerce_common_value(args_typed.remove(0), &target, func.span)?;
            args_typed.push(argument);
            arg_types[0] = map;
        }

        let needs_boolean_args = matches!(name.as_str(), "bool_or" | "bool_and" | "count_if");
        if needs_boolean_args {
            let boolean = novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true);
            args_typed = args_typed
                .into_iter()
                .map(|arg| {
                    if arg.value_type.data_type() == &DataType::Null {
                        self.coerce_common_value(arg, &boolean, func.span)
                    } else {
                        Ok(arg)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            arg_types = args_typed
                .iter()
                .map(|arg| arg.value_type.data_type().clone())
                .collect();
        }

        if matches!(
            name.as_str(),
            "approx_distinct"
                | "approx_percentile"
                | "approx_most_frequent"
                | "approx_set"
                | "qdigest_agg"
                | "numeric_histogram"
                | "tdigest_agg"
        ) {
            args_typed = args_typed
                .into_iter()
                .enumerate()
                .map(|(index, argument)| {
                    if let Some(data_type) = approximate_aggregate_target(
                        &name,
                        index,
                        arg_types.len(),
                        &argument.value_type,
                    ) {
                        let target = novarocks_scalar_types::FunctionValueType::new(
                            data_type,
                            argument.value_type.nullable(),
                        );
                        self.coerce_common_value(argument, &target, func.span)
                    } else {
                        Ok(argument)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            arg_types = args_typed
                .iter()
                .map(|argument| argument.value_type.data_type().clone())
                .collect();
        }

        if name == "listagg" && args_typed.len() == 5 {
            let text = args_typed[0].value_type.data_type().clone();
            if !matches!(text, DataType::Utf8 | DataType::Utf8View)
                || args_typed[0].value_type.logical_type()
                    != novarocks_scalar_types::ValueLogicalType::Physical
            {
                return Err(AnalyzeError::type_mismatch(
                    "LISTAGG requires VARCHAR input",
                    arg_exprs[0].span(),
                ));
            }
            for (index, expected) in [
                (1, text.clone()),
                (2, DataType::Boolean),
                (3, text),
                (4, DataType::Boolean),
            ] {
                if args_typed[index].value_type.data_type() == &DataType::Null {
                    let target =
                        novarocks_scalar_types::FunctionValueType::new(expected.clone(), true);
                    let argument =
                        self.coerce_common_value(args_typed.remove(index), &target, func.span)?;
                    args_typed.insert(index, argument);
                    arg_types[index] = expected;
                }
            }
        }

        if matches!(name.as_str(), "min" | "max") && args_typed.len() == 2 {
            let n = &args_typed[1].value_type;
            if n.logical_type() == novarocks_scalar_types::ValueLogicalType::Physical
                && matches!(
                    n.data_type(),
                    DataType::Null | DataType::Int8 | DataType::Int16 | DataType::Int32
                )
            {
                let bigint =
                    novarocks_scalar_types::FunctionValueType::new(DataType::Int64, n.nullable());
                let limit = self.coerce_common_value(args_typed.remove(1), &bigint, func.span)?;
                args_typed.push(limit);
                arg_types[1] = DataType::Int64;
            }
        }

        if name == "count_if" && is_distinct && func.window.is_none() {
            return Err(AnalyzeError::invalid_query_shape(
                "Unexpected input '(', the most similar input is {<EOF>, ';'}.",
                func.span,
            ));
        }

        let analyze_order = |name: &str, ignores_order: bool| {
            func.check_argument_count(name)?;
            match func.original {
                Some(call) => {
                    self.extract_function_order_by(call, scope, &distinct_columns, ignores_order)
                }
                None => Ok(Vec::new()),
            }
        };

        // Trino checks aggregate modifiers before physical specialization.
        // Only revisit them here when selection could not produce a binding.
        let check_modifiers = |error: AnalyzeError| {
            if error.kind() == AnalyzeErrorKind::FunctionImplementationMissing
                && let Some(call) = func.original
            {
                if call.window.is_some() {
                    self.validate_window_modifiers(call, true)?;
                } else if let Some(filter) = &call.filter {
                    self.analyze_aggregate_filter(filter, scope)?;
                }
            }
            Err(error)
        };

        // Check for window function: func(...) OVER (...)
        if let Some((window_type, window)) = analyzed_window {
            let window_only = self.function_catalog.contains_window(&name);
            let (aggregate_binding, mut func_order_by) = if window_only {
                (None, Vec::new())
            } else {
                if !self.function_catalog.contains_aggregate(&name) {
                    let known_scalar = self
                        .function_catalog
                        .recognizes_scalar_name(&name, &arg_types, self.control)
                        .map_err(AnalyzeError::function_resolution)?;
                    if !known_scalar {
                        if self.function_catalog.name_diagnostic(&name).is_some() {
                            return Err(AnalyzeError::unsupported_expression(
                                format!(
                                    "builtin function `{name}` has no admitted selected scalar implementation"
                                ),
                                func.span,
                            ));
                        }
                        return Err(func.unknown_function(&name));
                    }
                    return Err(AnalyzeError::unsupported_expression(
                        format!("function {name} is not supported with OVER clause"),
                        func.span,
                    ));
                }
                let (binding, order) = resolve_aggregate_function_call_with_order(
                    &self.binding_finalizer(),
                    &name,
                    is_distinct,
                    &args_typed,
                    |ignores_order| analyze_order(&name, ignores_order),
                    self.constant_policy,
                    self.purpose,
                    AggregateCallSite::Window(func.span),
                )
                .or_else(check_modifiers)?;
                let retained = if binding
                    .aggregate_semantics()
                    .is_some_and(novarocks_functions::AggregateSemantics::ignores_input_order)
                {
                    &[][..]
                } else {
                    order.as_slice()
                };
                (
                    Some(self.with_aggregate_state_source(binding, is_distinct, retained)?),
                    order,
                )
            };
            if let Some(call) = func.original {
                self.validate_window_modifiers(call, aggregate_binding.is_some())?;
            }
            // Each projection or sort key rewrite drains its own collection.
            // Repeated uses of one definition share a placeholder identity.
            for info in window.subqueries.iter() {
                self.check_control()?;
                let mut collected = self.collected_subqueries.borrow_mut();
                if !collected.iter().any(|other| other.id == info.id) {
                    collected.push(info.clone());
                }
            }
            let partition_by = Rc::unwrap_or_clone(window.partition_by);
            let order_by = Rc::unwrap_or_clone(window.order_by);
            let window_frame = window.frame;
            let ordinals = self.described_arguments(&args_typed);
            let binding = if let Some(aggregate) = &aggregate_binding {
                aggregate.clone()
            } else {
                let (coerced, binding) = bind_window_call(
                    &self.binding_finalizer(),
                    &name,
                    args_typed,
                    func.span,
                    self.constant_policy,
                )?;
                let id = binding.function_id.as_str();
                let offset = matches!(id, "builtin.window/lead/v1" | "builtin.window/lag/v1");
                let ranking = matches!(
                    id,
                    "builtin.window/row_number/v1"
                        | "builtin.window/rank/v1"
                        | "builtin.window/dense_rank/v1"
                        | "builtin.window/percent_rank/v1"
                        | "builtin.window/cume_dist/v1"
                        | "builtin.window/ntile/v1"
                );
                if offset && order_by.is_empty() {
                    return Err(AnalyzeError::missing_order_by(
                        format!("{name} requires an ORDER BY window clause"),
                        window_type.span(),
                    ));
                }
                if (offset || ranking)
                    && let Some(span) = window.frame_span
                {
                    return Err(AnalyzeError::invalid_window_frame(
                        format!("Cannot specify a window frame for {name}"),
                        span,
                    ));
                }
                if ranking && func.null_treatment.is_some() {
                    return Err(AnalyzeError::at(
                        AnalyzeErrorKind::NullTreatmentNotAllowed,
                        format!("Cannot specify null treatment for {name}"),
                        func.span,
                    ));
                }
                args_typed = coerced;
                func_order_by = analyze_order(&name, false)?;
                if is_distinct || !func_order_by.is_empty() {
                    return Err(AnalyzeError::unsupported_expression(
                        format!("{name} does not support aggregate modifiers with OVER"),
                        func.span,
                    ));
                }
                binding
            };
            self.observe_argument_types(
                ordinals,
                binding
                    .selected
                    .argument_types
                    .iter()
                    .map(|target| match target {
                        novarocks_functions::FunctionArgumentType::Value(value) => Some(value),
                        novarocks_functions::FunctionArgumentType::Lambda { .. }
                        | novarocks_functions::FunctionArgumentType::CandidateGroup { .. } => None,
                    }),
            )?;
            let result = match &binding.selected.result_type {
                novarocks_functions::FunctionResultType::Scalar(result) => result.clone(),
                novarocks_functions::FunctionResultType::Relation(_) => {
                    unreachable!("window function cannot produce a relation")
                }
            };
            let ignore_nulls = matches!(func.null_treatment, Some(ast::NullTreatment::IgnoreNulls));
            return Ok(TypedExpr {
                kind: ExprKind::WindowCall {
                    key_sources: window.key_sources,
                    name,
                    args: (args_typed).into(),
                    distinct: is_distinct,
                    binding,
                    function_order_by: (func_order_by).into(),
                    aggregate_binding,
                    partition_by: (partition_by).into(),
                    order_by: (order_by).into(),
                    window_frame: window_frame.map(Into::into),
                    ignore_nulls,
                },
                value_type: result,
            });
        }

        // A misplaced window call still needs a matching overload. In particular,
        // invalid arguments must not be reported as a missing OVER clause.
        if self.function_catalog.contains_window(&name)
            && !self.function_catalog.contains_aggregate(&name)
            && !self
                .function_catalog
                .recognizes_scalar_name(&name, &arg_types, self.control)
                .map_err(AnalyzeError::function_resolution)?
        {
            bind_window_call(
                &self.binding_finalizer(),
                &name,
                args_typed,
                func.span,
                self.constant_policy,
            )?;
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::MissingOver,
                format!("Window function {name} requires an OVER clause"),
                func.span,
            ));
        }

        if name == "if" && !args_typed.is_empty() {
            let condition = self.require_boolean_predicate(
                args_typed.remove(0),
                "IF condition",
                original_arguments[0].span(),
            )?;
            args_typed.insert(0, condition);
        }

        if is_aggregate_function(self.function_catalog, &name) {
            let (signature, func_order_by) = resolve_aggregate_function_call_with_order(
                &self.binding_finalizer(),
                &name,
                is_distinct,
                &args_typed,
                |ignores_order| analyze_order(&name, ignores_order),
                self.constant_policy,
                self.purpose,
                AggregateCallSite::Group(func.span),
            )
            .or_else(check_modifiers)?;
            if self.purpose.materializes_mv_sketch_accuracy()
                && !is_distinct
                && func_order_by.is_empty()
                && func.original.is_some_and(|call| call.filter.is_none())
            {
                super::mv_sketch_accuracy::materialize_selected_accuracy(
                    self,
                    effective_arg_exprs,
                    &mut args_typed,
                    &signature,
                )?;
            }
            let signature =
                self.with_aggregate_state_source(signature, is_distinct, &func_order_by)?;
            self.observe_argument_types(
                self.described_arguments(&args_typed),
                signature
                    .selected
                    .argument_types
                    .iter()
                    .map(|target| match target {
                        novarocks_functions::FunctionArgumentType::Value(value) => Some(value),
                        novarocks_functions::FunctionArgumentType::Lambda { .. }
                        | novarocks_functions::FunctionArgumentType::CandidateGroup { .. } => None,
                    }),
            )?;
            let value_type = crate::functions::aggregate_result_type(&signature).clone();
            return Ok(TypedExpr {
                kind: ExprKind::AggregateCall {
                    occurrence: crate::analysis::AggregateOccurrence::new(),
                    filter: None,
                    name,
                    args: (args_typed).into(),
                    distinct: is_distinct,
                    order_by: (func_order_by).into(),
                    resolved: signature,
                },
                value_type,
            });
        }

        if let Some(scalar) = self.function_catalog.session_scalar(&name) {
            if scalar.bind(args_typed.len()).is_err()
                || is_distinct
                || func.null_treatment.is_some()
            {
                return Err(AnalyzeError::unknown_function(
                    format!("No matching signature for function {name}"),
                    func.span,
                ));
            }
            analyze_order(&name, false)?;
            return self.type_session_scalar(scalar, func.span);
        }

        let shape = if func.original.is_none() && name == "coalesce" {
            NodeShape::Coalesce
        } else {
            NodeShape::CatalogCall {
                name: &name,
                expected_result: None,
            }
        };
        let bound = self
            .type_scalar_call_at_arguments(shape, args_typed, effective_arg_exprs, func.span)
            .map_err(|error| {
                if error.kind() != AnalyzeErrorKind::UnknownFunction {
                    return error;
                }
                if self.function_catalog.name_diagnostic(&name).is_some() {
                    return AnalyzeError::unsupported_expression(
                        format!("builtin function `{name}` has no admitted selected scalar implementation"),
                        func.span,
                    );
                }
                match self
                    .function_catalog
                    .recognizes_scalar_name(&name, &arg_types, self.control)
                {
                    Ok(false) => func.unknown_function(&name),
                    _ => error,
                }
            })?;
        analyze_order(&name, false)?;
        Ok(TypedExpr {
            value_type: bound.value_type().clone(),
            kind: ExprKind::FunctionCall {
                volatility: bound.binding.semantics.volatility,
                name,
                args: bound.args.into(),
                distinct: is_distinct,
                binding: bound.binding,
            },
        })
    }

    fn reduce_arguments(
        &self,
        args: &[&ast::Expr],
        scope: &AnalyzerScope,
        span: Span,
    ) -> Result<Vec<TypedExpr>, AnalyzeError> {
        use super::helpers::with_nullability;
        use novarocks_functions::aggregate_callback::ReduceState;
        use novarocks_scalar_types::{FunctionParameterTypes, FunctionValueType};
        let mismatch =
            || AnalyzeError::unknown_function("No matching signature for reduce_agg", span);
        let [
            input,
            initial,
            ast::Expr::Lambda(update),
            ast::Expr::Lambda(combine),
        ] = args
        else {
            return Err(mismatch());
        };
        let input = self.analyze_expr(input, scope)?;
        let initial = self.analyze_expr(initial, scope)?;
        let bind =
            |lambda: &ast::LambdaExpr, state: &FunctionValueType, rhs: &FunctionValueType| {
                if lambda.arguments.len() != 2 {
                    return Err(mismatch());
                }
                let nullable = ReduceState::for_type(state) == Some(ReduceState::Slice);
                let types = FunctionParameterTypes::from_pure_boxed(Box::new([
                    with_nullability(state.clone(), nullable),
                    with_nullability(rhs.clone(), false),
                ]));
                let (params, body) = scope.bind_lambda(lambda, &types, self)?;
                if any_expression(&body, &|child| {
                    matches!(child.kind, ExprKind::ColumnRef { .. })
                }) {
                    return Err(AnalyzeError::internal(
                        "reduce_agg callback references an unavailable input column",
                    ));
                }
                Ok(TypedExpr {
                    value_type: body.value_type.clone(),
                    kind: ExprKind::LambdaFunction {
                        params,
                        body: ast::AstBox::new(body),
                    },
                })
            };
        // The state variable is constrained by both callback results.
        // A wider result changes the formal parameters of both bodies.
        let mut state = initial.value_type.clone();
        // Trino 484 SignatureBinder.SOLVE_ITERATION_LIMIT. Decimal arithmetic
        // can keep widening the return type on every pass.
        const SOLVE_ITERATION_LIMIT: usize = 4;
        for _ in 0..SOLVE_ITERATION_LIMIT {
            self.check_control()?;
            let update = bind(update, &state, &input.value_type)?;
            let next = self.require_common_trino_type(&state, &update.value_type, span)?;
            let combine = bind(combine, &next, &next)?;
            let next = self.require_common_trino_type(&next, &combine.value_type, span)?;
            if !next.same_value_domain(&state) {
                state = next;
                continue;
            }
            if !update.value_type.same_value_domain(&state)
                || !combine.value_type.same_value_domain(&state)
            {
                return Err(mismatch());
            }
            if ReduceState::for_type(&state).is_none() {
                return Err(AnalyzeError::unsupported_expression(
                    "State type not supported for reduce_agg",
                    span,
                ));
            }
            let initial = self.coerce_common_value(initial, &state, span)?;
            return Ok(vec![input, initial, update, combine]);
        }
        Err(AnalyzeError::internal(
            "reduce_agg state type did not converge",
        ))
    }

    fn analyze_collection_lambda(
        &self,
        func: FunctionMetadata<'_>,
        name: String,
        collection: Vec<TypedExpr>,
        lambdas: &[&ast::LambdaExpr],
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let arities = lambdas
            .iter()
            .map(|lambda| lambda.arguments.len())
            .collect::<Vec<_>>();
        let candidate = self.begin_collection_lambda(&name, &collection, &arities, func.span)?;
        if func.window.is_some() {
            return Err(AnalyzeError::unsupported_expression(
                format!("function {name} is not supported with OVER clause"),
                func.span,
            ));
        }
        if let Some(filter) = func.original.and_then(|original| original.filter.as_ref()) {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::FunctionNotAggregate,
                "FILTER requires an aggregate function",
                filter.span(),
            ));
        }
        if func.distinct || func.order_by.is_some() {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::FunctionNotAggregate,
                "DISTINCT and ORDER BY require an aggregate function",
                func.span,
            ));
        }
        if func.null_treatment.is_some() {
            return Err(AnalyzeError::unsupported_expression(
                "Null treatment requires a window function",
                func.span,
            ));
        }
        let bound =
            self.finish_collection_lambda(candidate, collection, lambdas, scope, func.span)?;
        func.check_argument_count(&name)?;
        Ok(TypedExpr {
            value_type: bound.value_type().clone(),
            kind: ExprKind::FunctionCall {
                name,
                volatility: bound.binding.semantics.volatility,
                args: bound.args.into(),
                distinct: false,
                binding: bound.binding,
            },
        })
    }

    fn with_aggregate_state_source(
        &self,
        binding: crate::binding::SqlFunctionBinding,
        distinct: bool,
        order_by: &[SortItem],
    ) -> Result<crate::binding::SqlFunctionBinding, AnalyzeError> {
        use novarocks_scalar_types::{
            AggregateStateInterpretation, AggregateStateOrderKey, AggregateStateOrderKeys,
            CompileCheckpoints, CompileControlError, CompilePhase,
        };
        let mut work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)
            .map_err(AnalyzeError::control)?;
        let mut keys = Vec::new();
        keys.try_reserve_exact(order_by.len())
            .map_err(|_| AnalyzeError::control(CompileControlError::ResourceExhausted))?;
        for key in order_by {
            keys.push(AggregateStateOrderKey {
                ascending: key.asc,
                nulls_first: key.nulls_first,
            });
            work.step().map_err(AnalyzeError::control)?;
        }
        work.finish().map_err(AnalyzeError::control)?;
        Ok(
            binding.with_aggregate_state_source(AggregateStateInterpretation {
                distinct,
                order_keys: AggregateStateOrderKeys::from_pure_boxed(keys.into_boxed_slice()),
            }),
        )
    }

    /// Extract ORDER BY clauses from within function arguments (e.g. array_agg(x ORDER BY y)).
    fn extract_function_order_by(
        &self,
        func: &ast::FunctionCall,
        scope: &AnalyzerScope,
        distinct_columns: &[crate::column_id::ColumnId],
        ignores_order: bool,
    ) -> Result<Vec<SortItem>, AnalyzeError> {
        let name = lookup_name(&func.name);
        let trino_order = matches!(name.as_deref(), Some("listagg" | "array_agg"));
        let ordered_aggregate = matches!(
            name.as_deref(),
            Some("multimap_agg" | "qdigest_agg" | "merge")
        );
        // Only grouped DISTINCT requires ORDER BY expressions to occur in
        // the arguments. Windows include retained sort keys in row identity.
        let distinct_order = func.distinct
            && func.window.is_none()
            && (trino_order || ignores_order || ordered_aggregate);
        let distinct_arguments = if distinct_order {
            func.arguments
                .iter()
                .map(|argument| ordered_aggregate_syntax(&argument.value))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            Vec::new()
        };
        if let Some(order_by) = &func.order_by {
            if order_by.items.is_empty() {
                return Err(AnalyzeError::invalid_argument(
                    "ORDER BY requires a sort key",
                    order_by.span,
                ));
            }
            let mut items = Vec::with_capacity(order_by.items.len());
            for ob in &order_by.items {
                let typed = self.analyze_expr(&ob.sort_key, scope)?;
                if let Some(leaf) = typed.value_type.value_type().non_comparable_leaf() {
                    return Err(AnalyzeError::type_mismatch(
                        format!(
                            "Aggregate ORDER BY requires an orderable key, but {leaf} is not orderable"
                        ),
                        ob.sort_key.span(),
                    ));
                }
                // Grouped ARRAY_AGG and LISTAGG diagnose JSON in overload binding,
                // including when the payload is a prepared parameter.
                let binding_checks_json = trino_order
                    && func.window.is_none()
                    && typed.value_type.value_type().contains_json_leaf();
                if !binding_checks_json
                    && !novarocks_functions::position_order::is_orderable_type(
                        typed.value_type.value_type(),
                        &mut || self.check_control(),
                    )?
                {
                    return Err(AnalyzeError::type_mismatch(
                        "Aggregate ORDER BY requires an orderable key",
                        ob.sort_key.span(),
                    ));
                }
                if distinct_order
                    && !matches!(&typed.kind, ExprKind::ColumnRef { column_id, .. }
                        if distinct_columns.contains(column_id))
                    && !distinct_arguments.contains(&ordered_aggregate_syntax(&ob.sort_key)?)
                {
                    return Err(AnalyzeError::expression_not_in_distinct(
                        "For aggregate function with DISTINCT, ORDER BY expressions must appear in arguments",
                        ob.span,
                    ));
                }
                let (asc, nulls_first) = super::helpers::sort_item_flags(ob);
                items.push(SortItem {
                    expr: typed,
                    asc,
                    nulls_first,
                });
            }
            return Ok(items);
        }
        Ok(vec![])
    }

    fn validate_window_modifiers(
        &self,
        call: &ast::FunctionCall,
        aggregate: bool,
    ) -> Result<(), AnalyzeError> {
        if let Some(filter) = &call.filter {
            return Err(AnalyzeError::unsupported_expression(
                "FILTER is not supported for window functions",
                filter.span(),
            ));
        }
        self.reject_windows(
            call.arguments.iter().map(|arg| &arg.value).chain(
                call.order_by
                    .iter()
                    .flat_map(|order| &order.items)
                    .map(|key| &key.sort_key),
            ),
            AnalyzeErrorKind::NestedWindow,
            "Cannot nest window functions inside window function arguments",
        )?;
        if aggregate && call.null_treatment.is_some() {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::NullTreatmentNotAllowed,
                "Cannot specify null treatment for an aggregate window function",
                call.span,
            ));
        }
        Ok(())
    }

    pub(super) fn reject_windows<'e>(
        &self,
        expressions: impl Iterator<Item = &'e ast::Expr>,
        kind: AnalyzeErrorKind,
        message: &'static str,
    ) -> Result<(), AnalyzeError> {
        struct NestedWindow<'a, 'catalog> {
            analyzer: &'a super::AnalyzerContext<'catalog>,
            error: Option<AnalyzeError>,
            kind: AnalyzeErrorKind,
            message: &'static str,
        }
        impl ast::Visit for NestedWindow<'_, '_> {
            fn visit_query(&mut self, _: &ast::Query) {}

            #[recursive::recursive]
            fn visit_expr(&mut self, expr: &ast::Expr) {
                if self.error.is_some() {
                    return;
                }
                if let Err(error) = self.analyzer.check_control() {
                    self.error = Some(error);
                } else if matches!(expr, ast::Expr::FunctionCall(f) if f.window.is_some())
                    || matches!(expr, ast::Expr::WindowOperation(_))
                {
                    self.error = Some(AnalyzeError::at(self.kind, self.message, expr.span()));
                } else {
                    ast::walk_expr(self, expr);
                }
            }
        }
        let mut nested = NestedWindow {
            analyzer: self,
            error: None,
            kind,
            message,
        };
        for expr in expressions {
            ast::Visit::visit_expr(&mut nested, expr);
            if let Some(error) = nested.error {
                return Err(error);
            }
        }
        Ok(())
    }

    // Design: ADR-0400 (docs/adr/ADR-0400-resolve-window-definitions-before-normalizing-calls.md)
    pub(super) fn analyze_window_definitions(
        &self,
        definitions: &[ast::WindowDefinition],
        scope: &AnalyzerScope,
    ) -> Result<(), AnalyzeError> {
        if definitions.is_empty() {
            return Ok(());
        }
        let state = self.grouping_scope.borrow().clone().expect("SELECT scope");
        for definition in definitions {
            self.check_control()?;
            // Type-check even unused definitions, but only introduce their
            // subqueries into an Apply when a call consumes the keys.
            let first = self.collected_subqueries.borrow().len();
            let mut window = self.analyze_window_spec(&definition.specification, scope, true)?;
            let mut collected = self.collected_subqueries.borrow_mut();
            if collected.len() > first {
                Rc::make_mut(&mut window.subqueries).extend(collected.drain(first..));
            }
            state
                .windows
                .borrow_mut()
                .insert(definition.name.canonical_window_name(), window);
        }
        Ok(())
    }

    fn named_window(&self, name: &ast::Ident) -> Result<ResolvedWindow, AnalyzeError> {
        self.grouping_scope
            .borrow()
            .as_ref()
            .and_then(|state| {
                state
                    .windows
                    .borrow()
                    .get(&name.canonical_window_name())
                    .cloned()
            })
            .ok_or_else(|| {
                AnalyzeError::at(
                    AnalyzeErrorKind::InvalidWindowReference,
                    format!("Cannot resolve WINDOW name {}", name.value),
                    name.span,
                )
            })
    }

    pub(super) fn check_grouped_window_definitions(
        &self,
        definitions: &[ast::WindowDefinition],
        keys: &[TypedExpr],
    ) -> Result<(), AnalyzeError> {
        // Unused definitions still have to be valid on the grouped rows.
        // Inherited keys have already been checked at their declaration.
        for definition in definitions {
            self.check_control()?;
            let window = self.named_window(&definition.name)?;
            let spec = &definition.specification;
            if let Some(frame) = &spec.window_frame {
                for input in window.frame.iter().flat_map(WindowFrame::inputs) {
                    self.check_grouped_window_inputs(input, keys, frame.span, true)?;
                }
            }
            for (key, syntax) in window.partition_by.iter().zip(&spec.partition_by) {
                self.check_grouped_window_inputs(key, keys, syntax.span(), true)?;
            }
            if let Some(order) = &spec.order_by {
                for (key, syntax) in window.order_by.iter().zip(&order.items) {
                    self.check_grouped_window_inputs(
                        &key.expr,
                        keys,
                        syntax.sort_key.span(),
                        true,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn analyze_window_spec(
        &self,
        spec: &ast::WindowSpecification,
        scope: &AnalyzerScope,
        definition: bool,
    ) -> Result<ResolvedWindow, AnalyzeError> {
        let mut window = if let Some(parent) = &spec.existing_window_name {
            let inherited = self.named_window(parent)?;
            if let Some(key) = spec.partition_by.first() {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::InvalidPartitionBy,
                    "WINDOW specification with named WINDOW reference cannot specify PARTITION BY",
                    key.span(),
                ));
            }
            if let Some(order) = &spec.order_by
                && !inherited.order_by.is_empty()
            {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::InvalidOrderBy,
                    "Cannot specify ORDER BY if referenced named WINDOW specifies ORDER BY",
                    order.span,
                ));
            }
            if inherited.frame_span.is_some() {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::InvalidWindowReference,
                    "Cannot reference named WINDOW containing frame specification",
                    parent.span,
                ));
            }
            inherited
        } else {
            ResolvedWindow::default()
        };
        if let Some(frame) = &spec.window_frame
            && let Some(reason) = unsupported_window_frame_reason(frame)
        {
            return Err(AnalyzeError::unsupported_expression(reason, frame.span));
        }
        self.reject_windows(
            window_inputs(spec),
            AnalyzeErrorKind::NestedWindow,
            "Cannot nest window functions inside window specification",
        )?;
        if definition {
            window.has_aggregate |=
                window_inputs(spec).any(|expr| self.expr_contains_aggregate(expr));
        }

        if definition && !spec.partition_by.is_empty() {
            window.key_sources.partition = Some(std::sync::Arc::new(()));
        }
        if definition && spec.order_by.is_some() {
            window.key_sources.order = Some(std::sync::Arc::new(()));
        }
        // PARTITION BY
        for (ordinal, expr) in spec.partition_by.iter().enumerate() {
            let key = self.analyze_expr(expr, scope)?;
            if let Some(leaf) = key.value_type.value_type().non_comparable_leaf() {
                return Err(AnalyzeError::type_mismatch(
                    format!("Window PARTITION BY cannot use a non-comparable {leaf} key"),
                    expr.span(),
                ));
            }
            if key.value_type.value_type().contains_json_leaf() {
                return Err(AnalyzeError::unsupported_query_shape(
                    format!(
                        "Window PARTITION BY key {} contains a JSON value",
                        ordinal + 1
                    ),
                    expr.span(),
                ));
            }
            if !novarocks_functions::position_order::is_orderable_type(
                key.value_type.value_type(),
                &mut || self.check_control(),
            )? {
                return Err(AnalyzeError::type_mismatch(
                    "Window PARTITION BY requires an orderable type",
                    expr.span(),
                ));
            }
            Rc::make_mut(&mut window.partition_by).push(key);
        }

        // ORDER BY
        if let Some(order) = &spec.order_by
            && order.items.is_empty()
        {
            return Err(AnalyzeError::invalid_argument(
                "ORDER BY requires a sort key",
                order.span,
            ));
        }
        for ob in spec.order_by.iter().flat_map(|order| &order.items) {
            self.check_control()?;
            let typed = self.analyze_expr(&ob.sort_key, scope)?;
            if let Some(leaf) = typed.value_type.value_type().non_comparable_leaf() {
                return Err(AnalyzeError::type_mismatch(
                    format!("Window ORDER BY cannot use a non-comparable {leaf} key"),
                    ob.sort_key.span(),
                ));
            }
            if typed.value_type.value_type().contains_json_leaf() {
                return Err(AnalyzeError::type_mismatch(
                    "Window ORDER BY key contains JSON, which is not orderable",
                    ob.sort_key.span(),
                ));
            }
            if !novarocks_functions::position_order::is_orderable_type(
                typed.value_type.value_type(),
                &mut || self.check_control(),
            )? {
                return Err(AnalyzeError::type_mismatch(
                    "Window ORDER BY requires an orderable type",
                    ob.sort_key.span(),
                ));
            }
            let (asc, nulls_first) = super::helpers::sort_item_flags(ob);
            Rc::make_mut(&mut window.order_by).push(SortItem {
                expr: typed,
                asc,
                nulls_first,
            });
        }

        // Window frame
        if let Some(ref frame) = spec.window_frame {
            window.frame_span = Some(frame.span);
            let frame_type = match frame.units {
                ast::WindowFrameUnits::Rows => WindowFrameType::Rows,
                ast::WindowFrameUnits::Range => WindowFrameType::Range,
                ast::WindowFrameUnits::Groups => WindowFrameType::Groups,
            };
            use ast::WindowFrameBound as Bound;
            let end = frame.end_bound.as_ref();
            if matches!(frame.start_bound, Bound::Following(None, _))
                || matches!(end, Some(Bound::Preceding(None, _)))
                || (matches!(frame.start_bound, Bound::CurrentRow(_))
                    && matches!(end, Some(Bound::Preceding(..))))
                || (matches!(frame.start_bound, Bound::Following(..))
                    && !matches!(end, Some(Bound::Following(..))))
            {
                return Err(AnalyzeError::invalid_window_frame(
                    "Window frame start cannot follow frame end",
                    frame.span,
                ));
            }
            let analyze =
                |bound| self.analyze_window_bound(bound, scope, frame_type, &window.order_by);
            let start = analyze(&frame.start_bound)?;
            let end = end
                .map(analyze)
                .transpose()?
                .unwrap_or(WindowBound::CurrentRow);
            use novarocks_scalar_types::WindowFrameExclusion as Exclusion;
            let exclusion = match frame.exclusion {
                ast::WindowFrameExclusion::NoOthers => Exclusion::NoOthers,
                ast::WindowFrameExclusion::CurrentRow => Exclusion::CurrentRow,
                ast::WindowFrameExclusion::Group => Exclusion::Group,
                ast::WindowFrameExclusion::Ties => Exclusion::Ties,
            };
            window.frame = Some(WindowFrame {
                source: definition.then(Default::default),
                frame_type,
                start,
                end,
                exclusion,
            });
        }
        Ok(window)
    }

    fn analyze_window_bound(
        &self,
        bound: &ast::WindowFrameBound,
        scope: &AnalyzerScope,
        units: WindowFrameType,
        order: &[SortItem],
    ) -> Result<WindowBound, AnalyzeError> {
        use ast::{AstBox, WindowFrameBound as Bound};
        use novarocks_scalar_types::{
            OperatorFunction, TemporalType, WindowFrameOffset as Offset, is_numeric_value_type,
        };
        let (expr, preceding) = match bound {
            Bound::CurrentRow(_) => return Ok(WindowBound::CurrentRow),
            Bound::Preceding(None, _) => return Ok(WindowBound::UnboundedPreceding),
            Bound::Following(None, _) => return Ok(WindowBound::UnboundedFollowing),
            Bound::Preceding(Some(expr), _) => (expr, true),
            Bound::Following(Some(expr), _) => (expr, false),
        };
        let span = expr.span();
        if units != WindowFrameType::Rows && order.is_empty() {
            return Err(AnalyzeError::missing_order_by(
                "Window frame with offset requires ORDER BY",
                span,
            ));
        }
        if units == WindowFrameType::Range && order.len() != 1 {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::InvalidOrderBy,
                "RANGE frame with offset requires exactly one sort item",
                span,
            ));
        }
        let value = self.analyze_expr(expr, scope)?;
        let ty = &value.value_type;
        let offset = if units != WindowFrameType::Range {
            if !is_numeric_value_type(ty)
                || !matches!(
                    ty.data_type(),
                    DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Decimal128(_, 0)
                        | DataType::Decimal256(_, 0)
                )
            {
                return Err(AnalyzeError::type_mismatch(
                    "Window frame offset must be an exact numeric with scale 0",
                    span,
                ));
            }
            Offset::Count(AstBox::new(self.checked_frame_offset(value, true, span)?))
        } else {
            let key = &order[0];
            let key_type = &key.expr.value_type;
            let compatible = if is_numeric_value_type(key_type) {
                is_numeric_value_type(ty)
            } else {
                (key_type.value_type().temporal().is_some()
                    || matches!(
                        key_type.data_type(),
                        DataType::Date32 | DataType::Timestamp(..) | DataType::Time64(_)
                    ))
                    && matches!(ty.value_type().temporal(), Some(TemporalType::Interval(_)))
            };
            if !compatible {
                return Err(AnalyzeError::type_mismatch(
                    "RANGE frame offset is not compatible with the sort key",
                    span,
                ));
            }
            let value = self.checked_frame_offset(value, false, span)?;
            let op = if preceding == key.asc {
                OperatorFunction::Subtract
            } else {
                OperatorFunction::Add
            };
            let boundary = self
                .analyze_binary_operator(op, key.expr.clone(), value, span)
                .map_err(|e| e.at_type_mismatch(span))?;
            let comparison_key =
                self.coerce_common_value(key.expr.clone(), &boundary.value_type, span)?;
            Offset::Range {
                boundary: AstBox::new(boundary),
                comparison_key: AstBox::new(comparison_key),
            }
        };
        Ok(if preceding {
            WindowBound::Preceding(offset)
        } else {
            WindowBound::Following(offset)
        })
    }

    fn checked_frame_offset(
        &self,
        value: TypedExpr,
        count: bool,
        span: Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        use novarocks_functions::{FunctionBindingRequest, FunctionId, FunctionResultType};
        let name = if count {
            "window_frame_distance"
        } else {
            "window_frame_offset"
        };
        let function = FunctionId::try_new(format!("builtin.scalar/{name}/v1"))
            .expect("frozen frame projection identity");
        let argument =
            crate::analysis::function_argument(&value, self.constant_policy, self.control)
                .map_err(AnalyzeError::function_binding)?;
        let selected = self
            .function_catalog
            .resolve_trusted_scalar_binding(
                &function,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &[argument],
                    logical_argument_count: 1,
                },
                self.control,
            )
            .map_err(AnalyzeError::function_binding)
            .map_err(|e| e.at_type_mismatch(span))?;
        let binding = self.binding_finalizer().finish(selected, name, span)?;
        let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
            return Err(AnalyzeError::internal(
                "frame projection must return a scalar",
            ));
        };
        Ok(TypedExpr {
            value_type: result.clone(),
            kind: ExprKind::FunctionCall {
                volatility: binding.semantics.volatility,
                name: name.to_string(),
                binding,
                args: vec![value].into(),
                distinct: false,
            },
        })
    }

    // -----------------------------------------------------------------------
    // Aggregate detection
    // -----------------------------------------------------------------------

    /// Check if any projection item contains an aggregate function call.
    pub(super) fn select_has_aggregate_functions(&self, projection: &[ast::SelectItem]) -> bool {
        for item in projection {
            let expr = match item {
                ast::SelectItem::SingleColumn(column) => &column.expression,
                ast::SelectItem::AllColumns(columns) => match &columns.target {
                    Some(target) => target,
                    None => continue,
                },
            };
            if self.expr_contains_aggregate(expr) {
                return true;
            }
        }
        false
    }

    fn case_contains_aggregate(
        &self,
        clauses: &[ast::WhenClause],
        default: Option<&ast::Expr>,
    ) -> bool {
        clauses.iter().any(|clause| {
            matches!(&clause.match_value, ast::WhenMatch::Operand(value) if self.expr_contains_aggregate(value)) || self.expr_contains_aggregate(&clause.result)
        }) || default.is_some_and(|value| self.expr_contains_aggregate(value))
    }

    fn json_path_contains_aggregate(&self, invocation: &ast::JsonPathInvocation) -> bool {
        self.expr_contains_aggregate(&invocation.input_expression)
            || invocation
                .path_parameters
                .iter()
                .any(|input| self.expr_contains_aggregate(&input.parameter))
    }

    /// Whether the name is an aggregate function. A call with OVER is a window
    /// function all the same.
    pub(super) fn is_aggregate_call(&self, call: &ast::FunctionCall) -> bool {
        self.is_aggregate_name(&call.name)
    }

    pub(super) fn is_aggregate_name(&self, name: &ast::ObjectName) -> bool {
        lookup_name(name).is_some_and(|name| {
            is_aggregate_function(self.function_catalog, &name)
                || analyzer_aggregate_alias(&name).is_some()
        })
    }

    /// Recursively check if an expression contains an aggregate function call.
    /// Window functions (with OVER) are NOT counted as aggregates.
    #[recursive::recursive]
    pub(super) fn expr_contains_aggregate(&self, expr: &ast::Expr) -> bool {
        match expr {
            ast::Expr::JsonQuery(node) => self.json_path_contains_aggregate(&node.path_invocation),
            ast::Expr::JsonExists(node) => self.json_path_contains_aggregate(&node.path_invocation),
            ast::Expr::JsonValue(node) => {
                self.json_path_contains_aggregate(&node.path_invocation)
                    || node
                        .empty_default
                        .as_ref()
                        .is_some_and(|value| self.expr_contains_aggregate(value))
                    || node
                        .error_default
                        .as_ref()
                        .is_some_and(|value| self.expr_contains_aggregate(value))
            }
            ast::Expr::JsonConstructor(node) => self.expr_contains_aggregate(&node.expression),
            ast::Expr::JsonSerialize(node) => self.expr_contains_aggregate(&node.expression),
            ast::Expr::JsonObject(node) => node.members.iter().any(|member| {
                self.expr_contains_aggregate(&member.key)
                    || self.expr_contains_aggregate(&member.value)
            }),
            ast::Expr::JsonArray(node) => node
                .elements
                .iter()
                .any(|element| self.expr_contains_aggregate(&element.value)),
            ast::Expr::GroupingOperation(node) => node
                .grouping_columns
                .iter()
                .any(|value| self.expr_contains_aggregate(value)),
            ast::Expr::Trim(node) => {
                self.expr_contains_aggregate(&node.trim_source)
                    || node
                        .trim_character
                        .as_ref()
                        .is_some_and(|value| self.expr_contains_aggregate(value))
            }
            ast::Expr::Overlay(node) => {
                self.expr_contains_aggregate(&node.value)
                    || self.expr_contains_aggregate(&node.replacement)
                    || self.expr_contains_aggregate(&node.start)
                    || node
                        .length
                        .as_ref()
                        .is_some_and(|value| self.expr_contains_aggregate(value))
            }
            ast::Expr::Extract(node) => self.expr_contains_aggregate(&node.expression),
            ast::Expr::If(node) => {
                self.expr_contains_aggregate(&node.condition)
                    || self.expr_contains_aggregate(&node.true_value)
                    || node
                        .false_value
                        .as_ref()
                        .is_some_and(|value| self.expr_contains_aggregate(value))
            }
            ast::Expr::NullIf(node) => {
                self.expr_contains_aggregate(&node.first)
                    || self.expr_contains_aggregate(&node.second)
            }
            ast::Expr::Coalesce(node) => node
                .operands
                .iter()
                .any(|value| self.expr_contains_aggregate(value)),
            ast::Expr::Try(node) => self.expr_contains_aggregate(&node.inner),
            ast::Expr::Format(node) => node
                .arguments
                .iter()
                .any(|value| self.expr_contains_aggregate(value)),
            ast::Expr::FunctionCall(f) => {
                if let Some(window) = &f.window {
                    let reference = match window {
                        ast::Window::Reference(reference) => Some(&reference.name),
                        ast::Window::Specification(spec) => {
                            if window_inputs(spec).any(|expr| self.expr_contains_aggregate(expr)) {
                                return true;
                            }
                            spec.existing_window_name.as_ref()
                        }
                    };
                    if let Some(name) = reference
                        && self.grouping_scope.borrow().as_ref().is_some_and(|state| {
                            state
                                .windows
                                .borrow()
                                .get(&name.canonical_window_name())
                                .is_some_and(|window| window.has_aggregate)
                        })
                    {
                        return true;
                    }
                } else {
                    if self.is_aggregate_call(f) {
                        return true;
                    }
                }
                f.arguments
                    .iter()
                    .any(|argument| self.expr_contains_aggregate(&argument.value))
                    || f.order_by
                        .iter()
                        .flat_map(|order| &order.items)
                        .any(|item| self.expr_contains_aggregate(&item.sort_key))
            }
            ast::Expr::Binary(binary) => {
                self.expr_contains_aggregate(&binary.left)
                    || self.expr_contains_aggregate(&binary.right)
            }
            ast::Expr::Logical(logical) => logical
                .terms
                .iter()
                .any(|term| self.expr_contains_aggregate(term)),
            ast::Expr::Unary(unary) => self.expr_contains_aggregate(&unary.expression),
            ast::Expr::Predicated(node) => {
                self.expr_contains_aggregate(&node.value)
                    || match &node.predicate {
                        ast::Predicate::Comparison(p) => self.expr_contains_aggregate(&p.right),
                        ast::Predicate::DistinctFrom(p) => self.expr_contains_aggregate(&p.right),
                        ast::Predicate::Between(p) => {
                            self.expr_contains_aggregate(&p.min)
                                || self.expr_contains_aggregate(&p.max)
                        }
                        ast::Predicate::Like(p) => {
                            self.expr_contains_aggregate(&p.pattern)
                                || p.escape
                                    .as_ref()
                                    .is_some_and(|e| self.expr_contains_aggregate(e))
                        }
                        ast::Predicate::In(p) => match &p.value_list {
                            ast::Expr::InList(list) => {
                                list.values.iter().any(|e| self.expr_contains_aggregate(e))
                            }
                            _ => false,
                        },
                        _ => false,
                    }
            }
            ast::Expr::InList(list) => list.values.iter().any(|e| self.expr_contains_aggregate(e)),
            ast::Expr::Cast(cast) => self.expr_contains_aggregate(&cast.expression),
            ast::Expr::Array(array) => array
                .values
                .iter()
                .any(|item| self.expr_contains_aggregate(item)),
            ast::Expr::Row(structure) => structure
                .fields
                .iter()
                .any(|field| self.expr_contains_aggregate(&field.expression)),
            ast::Expr::Subscript(node) => {
                self.expr_contains_aggregate(&node.base)
                    || self.expr_contains_aggregate(&node.index)
            }
            ast::Expr::Dereference(node) => self.expr_contains_aggregate(&node.base),
            ast::Expr::ArrayWildcardSubscript(node) => self.expr_contains_aggregate(&node.base),
            ast::Expr::SearchedCase(case) => {
                self.case_contains_aggregate(&case.when_clauses, case.default_value.as_ref())
            }
            ast::Expr::SimpleCase(case) => {
                self.expr_contains_aggregate(&case.operand)
                    || self.case_contains_aggregate(&case.when_clauses, case.default_value.as_ref())
            }
            _ => false,
        }
    }
}

fn json_semantic_group_by_type_name(expr: &TypedExpr) -> Option<String> {
    fn declared(value: &novarocks_scalar_types::ValueTypeRef) -> Option<String> {
        use novarocks_scalar_types::{ValueKind, ValueLogicalType};
        match value.kind() {
            ValueKind::Nominal(ValueLogicalType::Json) => Some("json".to_string()),
            ValueKind::List(child) => declared(child).map(|inner| format!("array<{inner}>")),
            _ => None,
        }
    }
    declared(expr.value_type.value_type())
}

/// A carrier-compatible value is not authority to cross the JSON domain.
fn check_comparison_domains(
    left: &novarocks_scalar_types::FunctionValueType,
    right: &novarocks_scalar_types::FunctionValueType,
    operator: &str,
    span: novarocks_sql_parser::Span,
) -> Result<(), AnalyzeError> {
    use novarocks_scalar_types::ValueLogicalType;
    if let Some(leaf) = left
        .value_type()
        .non_comparable_leaf()
        .or_else(|| right.value_type().non_comparable_leaf())
    {
        return Err(AnalyzeError::type_mismatch(
            format!("Cannot apply operator {operator} to non-comparable {leaf}"),
            span,
        ));
    }
    let left_json = left.logical_type() == ValueLogicalType::Json;
    let right_json = right.logical_type() == ValueLogicalType::Json;
    if left_json != right_json
        && left.data_type() != &DataType::Null
        && right.data_type() != &DataType::Null
    {
        let label = |value: &novarocks_scalar_types::FunctionValueType| match value.logical_type() {
            ValueLogicalType::Json => "json".to_string(),
            ValueLogicalType::Variant => "variant".to_string(),
            _ => format!("{:?}", value.data_type()),
        };
        return Err(AnalyzeError::type_mismatch(
            format!(
                "Cannot apply operator: {} {operator} {}",
                label(left),
                label(right)
            ),
            span,
        ));
    }
    Ok(())
}

fn in_predicate_type_error(left: &DataType, right: &DataType) -> String {
    if data_type_is_complex(left) && data_type_is_complex(right) {
        "of in predict are not compatible".to_string()
    } else {
        "in predicate type does not support comparison".to_string()
    }
}

fn data_type_is_complex(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) | DataType::Struct(_)
    )
}

/// Strict unary operators retain NULL's own domain and still evaluate its child.
fn is_strict_null_value_type(value: &novarocks_scalar_types::FunctionValueType) -> bool {
    value.logical_type() == novarocks_scalar_types::ValueLogicalType::Physical
        && *value.data_type() == DataType::Null
        && value.nullable()
}

pub(super) struct BoundScalarCall {
    pub(super) args: Vec<TypedExpr>,
    pub(super) binding: crate::binding::SqlFunctionBinding,
    pub(super) operand_order: novarocks_expression::typing::CallOperandOrder,
}

impl BoundScalarCall {
    pub(super) fn value_type(&self) -> &novarocks_scalar_types::FunctionValueType {
        match &self.binding.selected.result_type {
            novarocks_functions::FunctionResultType::Scalar(result) => result,
            novarocks_functions::FunctionResultType::Relation(_) => {
                unreachable!("scalar function binding cannot have a relation result")
            }
        }
    }
}

fn select_scalar_binding_with_catalog(
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    name: &str,
    args: &[TypedExpr],
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<novarocks_functions::ResolvedFunctionBinding, AnalyzeError> {
    crate::analysis::select_scalar_function(function_catalog, name, args, constant_policy, control)
        .map_err(AnalyzeError::function_binding)
}

fn finish_selected_scalar_call(
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    selected: &novarocks_functions::ResolvedFunctionBinding,
    args: &[TypedExpr],
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<novarocks_functions::ResolvedFunctionBinding, AnalyzeError> {
    let arguments = args
        .iter()
        .map(|argument| crate::analysis::function_argument(argument, constant_policy, control))
        .collect::<Result<Vec<_>, _>>()
        .map_err(AnalyzeError::function_binding)?;
    catalog
        .finish_scalar_binding(
            &selected.function_id,
            &selected.selected.overload,
            novarocks_functions::FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: args.len(),
                expected_result_type: None,
            },
            control,
        )
        .map_err(AnalyzeError::function_binding)
}

pub(super) fn resolved_scalar_call_at(
    finalizer: &super::BindingFinalizer<'_>,
    name: &str,
    args: Vec<TypedExpr>,
    span: Span,
    constant_policy: novarocks_functions::ConstantValidation,
) -> Result<TypedExpr, AnalyzeError> {
    let function_catalog = finalizer.catalog;
    let control = finalizer.control;
    let binding =
        select_scalar_binding_with_catalog(function_catalog, name, &args, constant_policy, control)
            .map_err(|error| error.at_type_mismatch(span))?;
    if !selected_call_shape_matches_observed(
        &binding,
        args.len(),
        novarocks_functions::FunctionKind::Scalar,
        control,
    )? {
        return Err(AnalyzeError::type_mismatch(
            format!("function `{name}` selected an invalid call shape"),
            span,
        ));
    }
    let array_common = binding.function_id.as_str() == "builtin.scalar/__array_literal/v1";
    let args = args
        .into_iter()
        .zip(binding.selected.argument_types.iter())
        .map(|(argument, target)| match target {
            novarocks_functions::FunctionArgumentType::Value(_)
                if matches!(argument.kind, ExprKind::LambdaFunction { .. }) =>
            {
                Err(AnalyzeError::type_mismatch(
                    format!("function `{name}` selected a value target for a lambda argument"),
                    span,
                ))
            }
            novarocks_functions::FunctionArgumentType::Value(target) if array_common => {
                super::value_conversion::coerce_array_common_argument(
                    finalizer,
                    argument,
                    target,
                    constant_policy,
                    span,
                )
            }
            novarocks_functions::FunctionArgumentType::Value(target) => {
                coerce_selected_function_argument(
                    finalizer,
                    argument,
                    target,
                    constant_policy,
                    span,
                )
            }
            novarocks_functions::FunctionArgumentType::Lambda { .. }
                if matches!(argument.kind, ExprKind::LambdaFunction { .. }) =>
            {
                Ok(argument)
            }
            novarocks_functions::FunctionArgumentType::CandidateGroup { .. } => Err(
                AnalyzeError::internal("ordinary syntax selected a grouped IN argument"),
            ),
            novarocks_functions::FunctionArgumentType::Lambda { .. } => {
                Err(AnalyzeError::type_mismatch(
                    format!("function `{name}` selected a lambda target for a value argument"),
                    span,
                ))
            }
        })
        .collect::<Result<Vec<_>, AnalyzeError>>()
        .map_err(|error| error.at_type_mismatch(span))?;
    let exact =
        finish_selected_scalar_call(function_catalog, &binding, &args, constant_policy, control)
            .map_err(|error| error.at_type_mismatch(span))?;
    if !rebound_call_matches_observed(&binding, &exact, &args, control)? {
        return Err(AnalyzeError::type_mismatch(
            format!("function `{name}` lost the exact selected argument declaration"),
            span,
        ));
    }
    let binding = finalizer.finish(exact, name, span)?;
    let result = match &binding.selected.result_type {
        novarocks_functions::FunctionResultType::Scalar(result) => result.clone(),
        novarocks_functions::FunctionResultType::Relation(_) => {
            unreachable!("scalar function cannot produce a relation")
        }
    };
    Ok(TypedExpr {
        kind: ExprKind::FunctionCall {
            volatility: binding.semantics.volatility,
            name: name.to_string(),
            binding,
            args: (args).into(),
            distinct: false,
        },
        value_type: result,
    })
}

#[recursive::recursive]
pub(super) fn signed_int_literal_value(expr: &TypedExpr) -> Option<i64> {
    if let ExprKind::Literal(LiteralValue::Int(value)) = &expr.kind {
        return Some(*value);
    }
    let operand = crate::common::negation::typed_operand(expr)?;
    // Each original operation must fit its declared signed width before a
    // consuming parameter can widen the value.
    let value = signed_int_literal_value(operand)?.checked_neg()?;
    if expr.value_type.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical
        || !matches!(
            expr.value_type.data_type(),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    {
        return None;
    }
    checked_int_literal_for_target(value, expr.value_type.data_type()).ok()?;
    Some(value)
}

fn checked_int_literal_for_target(value: i64, target: &DataType) -> Result<(), String> {
    let fits = match target {
        DataType::Int8 => i8::try_from(value).is_ok(),
        DataType::Int16 => i16::try_from(value).is_ok(),
        DataType::Int32 => i32::try_from(value).is_ok(),
        DataType::Int64 => true,
        _ => return Ok(()),
    };
    if fits {
        Ok(())
    } else {
        let target_name = match target {
            DataType::Int8 => "tinyint",
            DataType::Int16 => "smallint",
            DataType::Int32 => "int",
            DataType::Int64 => "bigint",
            _ => unreachable!(),
        };
        Err(format!(
            "Cast argument {value} to {target_name} type failed"
        ))
    }
}

fn coerce_function_argument(
    expr: TypedExpr,
    target: &DataType,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
) -> Result<TypedExpr, String> {
    if *expr.value_type.data_type() == *target {
        return Ok(expr);
    }
    if let Some(value) = signed_int_literal_value(&expr)
        && matches!(
            target,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    {
        checked_int_literal_for_target(value, target)?;
        return Ok(TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(value)),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                target.clone(),
                expr.value_type.nullable(),
            ),
        });
    }
    if matches!(expr.value_type.data_type(), DataType::Null) {
        return Ok(TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: None,
                expr: novarocks_sql_parser::ast::AstBox::new(expr),
                target: target.clone(),
                decimal_overflow_policy,
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(target.clone(), true),
        });
    }
    let nullable = expr.value_type.nullable()
        || (expr.value_type.logical_type() == novarocks_scalar_types::ValueLogicalType::Physical
            && novarocks_functions::carrier_cast_can_produce_null_with_policy(
                expr.value_type.data_type(),
                target,
                decimal_overflow_policy,
                false,
            ))
        || timestamp_unit_cast_can_return_null(expr.value_type.data_type(), target);
    Ok(TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: None,
            expr: novarocks_sql_parser::ast::AstBox::new(expr),
            target: target.clone(),
            decimal_overflow_policy,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(target.clone(), nullable),
    })
}

/// The selected owner, rather than the carrier, declares an argument domain.
fn coerce_selected_function_argument(
    finalizer: &super::BindingFinalizer<'_>,
    expr: TypedExpr,
    target: &novarocks_scalar_types::FunctionValueType,
    constant_policy: novarocks_functions::ConstantValidation,
    span: Span,
) -> Result<TypedExpr, AnalyzeError> {
    let control = finalizer.control;
    let decimal_overflow_policy = finalizer.decimal_overflow_policy;
    if expr.value_type.same_value_domain(target) {
        // Window and aggregate arguments also consume the exact selected
        // array layout. Retain the source beneath a checked ARRAY conversion.
        if matches!(
            target.data_type(),
            DataType::List(_) | DataType::LargeList(_)
        ) && expr.value_type.data_type() != target.data_type()
        {
            return super::value_conversion::coerce_array_common_argument(
                finalizer,
                expr,
                target,
                constant_policy,
                span,
            );
        }
        let mut coerced =
            coerce_function_argument(expr, target.data_type(), decimal_overflow_policy)
                .map_err(AnalyzeError::internal)?;
        coerced.value_type =
            super::helpers::with_nullability(target.clone(), coerced.value_type.nullable());
        return Ok(coerced);
    }
    let nullable = expr.value_type.nullable()
        || (expr.value_type.logical_type() == novarocks_scalar_types::ValueLogicalType::Physical
            && target.logical_type() == novarocks_scalar_types::ValueLogicalType::Physical
            && novarocks_functions::carrier_cast_can_produce_null_with_policy(
                expr.value_type.data_type(),
                target.data_type(),
                decimal_overflow_policy,
                false,
            ))
        || timestamp_unit_cast_can_return_null(expr.value_type.data_type(), target.data_type())
        || (expr.value_type.logical_type() == novarocks_scalar_types::ValueLogicalType::LargeInt
            && target.logical_type() == novarocks_scalar_types::ValueLogicalType::Physical
            && matches!(
                target.data_type(),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ));
    let value_type = super::helpers::with_nullability(target.clone(), nullable);
    if super::value_conversion::constant_is_null(&expr, constant_policy, control)?
        || !novarocks_scalar_types::preserves_value_domains_observed(
            expr.value_type.value_type(),
            target.value_type(),
            |units| {
                control
                    .checkpoint(
                        novarocks_scalar_types::CompilePhase::Validate,
                        u32::try_from(units).expect("one checked semantic node"),
                    )
                    .map_err(AnalyzeError::control)
            },
        )?
    {
        return super::value_conversion::convert_value_domain(
            finalizer,
            expr,
            value_type,
            constant_policy,
            span,
        );
    }
    // An unchanged Arrow carrier can still require a semantic conversion,
    // such as widening the declared VARCHAR width of an array element. Keep
    // the original call and its exact result together below the conversion.
    if expr.value_type.data_type() == value_type.data_type()
        && matches!(&expr.kind, ExprKind::FunctionCall { .. })
    {
        return Ok(TypedExpr {
            kind: ExprKind::Cast {
                expr: novarocks_sql_parser::ast::AstBox::new(expr),
                target: value_type.data_type().clone(),
                decimal_overflow_policy,
                cast_mode: None,
            },
            value_type,
        });
    }
    // Ordinary carrier coercion retains its checked integer-literal
    // normalization and runtime narrowing policy. The selected owner still
    // supplies the complete target domain, including nested field facts.
    let mut coerced = coerce_function_argument(expr, target.data_type(), decimal_overflow_policy)
        .map_err(AnalyzeError::internal)?;
    coerced.value_type =
        super::helpers::with_nullability(target.clone(), coerced.value_type.nullable());
    Ok(coerced)
}

// These unit expansions use the existing safe Arrow cast, whose checked
// multiplication can produce NULL. Microsecond -> nanosecond is excluded:
// the installed cast owner reports overflow as an error for that pair.
fn timestamp_unit_cast_can_return_null(source: &DataType, target: &DataType) -> bool {
    matches!(
        (source, target),
        (
            DataType::Timestamp(TimeUnit::Second, _),
            DataType::Timestamp(
                TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond,
                _
            )
        ) | (
            DataType::Timestamp(TimeUnit::Millisecond, _),
            DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
        )
    )
}

// FIELD chooses one comparison family before ordinary argument binding. The
// frozen signature must contain this common type for every value and candidate.

fn selected_call_shape_matches_observed(
    binding: &novarocks_functions::ResolvedFunctionBinding,
    arity: usize,
    kind: novarocks_functions::FunctionKind,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, AnalyzeError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
    )
    .map_err(AnalyzeError::control)?;
    let matches = binding.kind == kind
        && binding.selected.argument_types.len() == arity
        && matches!(
            binding.selected.result_type,
            novarocks_functions::FunctionResultType::Scalar(_)
        );
    work.step().map_err(AnalyzeError::control)?;
    work.finish().map_err(AnalyzeError::control)?;
    Ok(matches)
}

/// Rebinding cannot change the call identity or the already-coerced argument
/// facts. The exact binding still owns its result and constant specialization.
fn rebound_call_matches_observed(
    first: &novarocks_functions::ResolvedFunctionBinding,
    exact: &novarocks_functions::ResolvedFunctionBinding,
    args: &[TypedExpr],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, AnalyzeError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
    )
    .map_err(AnalyzeError::control)?;
    let matches = (|| -> Result<bool, novarocks_functions::FunctionBindingError> {
        work.step()?;
        if exact.function_id != first.function_id
            || exact.selected.overload != first.selected.overload
            || exact.kind != first.kind
            || exact.selected.argument_types.len() != args.len()
            || !matches!(
                exact.selected.result_type,
                novarocks_functions::FunctionResultType::Scalar(_)
            )
        {
            return Ok(false);
        }
        for (target, arg) in exact.selected.argument_types.iter().zip(args.iter()) {
            work.step()?;
            match (target, &arg.kind) {
                (
                    novarocks_functions::FunctionArgumentType::Value(_),
                    ExprKind::LambdaFunction { .. },
                ) => return Ok(false),
                (novarocks_functions::FunctionArgumentType::Value(value), _) => {
                    if !value.exactly_equals_observed::<novarocks_functions::FunctionBindingError>(
                        &arg.value_type,
                        || work.step().map_err(Into::into),
                    )? {
                        return Ok(false);
                    }
                }
                (
                    novarocks_functions::FunctionArgumentType::Lambda {
                        parameter_types,
                        result_type,
                    },
                    ExprKind::LambdaFunction { params, body },
                ) => {
                    if parameter_types.len() != params.len() {
                        return Ok(false);
                    }
                    for (target, parameter) in parameter_types.iter().zip(params.iter()) {
                        work.step()?;
                        if !target
                            .exactly_equals_observed::<novarocks_functions::FunctionBindingError>(
                                &parameter.value_type,
                                || work.step().map_err(Into::into),
                            )?
                        {
                            return Ok(false);
                        }
                    }
                    if !result_type
                        .exactly_equals_observed::<novarocks_functions::FunctionBindingError>(
                            &body.value_type,
                            || work.step().map_err(Into::into),
                        )?
                    {
                        return Ok(false);
                    }
                }
                (
                    novarocks_functions::FunctionArgumentType::Lambda { .. }
                    | novarocks_functions::FunctionArgumentType::CandidateGroup { .. },
                    _,
                ) => return Ok(false),
            }
        }
        Ok(true)
    })();
    if let Err(error) = &matches
        && let Some(cause) = error.control_error()
    {
        return Err(AnalyzeError::control(cause));
    }
    work.finish().map_err(AnalyzeError::control)?;
    Ok(matches!(matches, Ok(true)))
}

/// Window-only selected arguments use the same carrier/domain conversion
/// author as ordinary calls, then retain the exact window selection.
#[cfg(test)]
pub(super) fn bind_window_function_call_with_catalog(
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    name: &str,
    args: Vec<TypedExpr>,
    span: Span,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(Vec<TypedExpr>, crate::binding::SqlFunctionBinding), AnalyzeError> {
    let finalizer =
        super::BindingFinalizer::ordinary(function_catalog, decimal_overflow_policy, control);
    bind_window_call(&finalizer, name, args, span, constant_policy)
}

pub(super) fn bind_window_call(
    finalizer: &super::BindingFinalizer<'_>,
    name: &str,
    args: Vec<TypedExpr>,
    span: Span,
    constant_policy: novarocks_functions::ConstantValidation,
) -> Result<(Vec<TypedExpr>, crate::binding::SqlFunctionBinding), AnalyzeError> {
    let function_catalog = finalizer.catalog;
    let control = finalizer.control;
    let make_arguments = |args: &[TypedExpr]| {
        args.iter()
            .map(|argument| crate::analysis::function_argument(argument, constant_policy, control))
            .collect::<Result<Vec<_>, _>>()
            .map_err(AnalyzeError::function_binding)
    };
    let arguments = make_arguments(&args)?;
    let binding = function_catalog
        .resolve_window_binding(name, &arguments, control)
        .map_err(|error| {
            if error == novarocks_functions::FunctionBindingError::NoMatchingOverload {
                let types = args
                    .iter()
                    .map(|arg| arg.value_type.data_type())
                    .collect::<Vec<_>>();
                return AnalyzeError::unknown_function(
                    format!(
                        "cannot bind window function `{name}` for argument types {types:?}: {error}"
                    ),
                    span,
                );
            }
            AnalyzeError::function_binding(error).at_type_mismatch(span)
        })?;
    if !selected_call_shape_matches_observed(
        &binding,
        args.len(),
        novarocks_functions::FunctionKind::Window,
        control,
    )? {
        return Err(AnalyzeError::type_mismatch(
            format!("window function `{name}` selected an invalid call shape"),
            span,
        ));
    }
    let preserves_original_offset_source = matches!(
        binding.function_id.as_str(),
        "builtin.window/lead/v1" | "builtin.window/lag/v1" | "builtin.window/nth_value/v1"
    );
    let args = args
        .into_iter()
        .zip(binding.selected.argument_types.iter())
        .map(|(arg, target)| match target {
            novarocks_functions::FunctionArgumentType::Value(value)
                if preserves_original_offset_source
                    && arg.value_type.data_type() != value.data_type()
                    && crate::optimizer::scalar_expr::lossless_signed_widening(
                        &arg.value_type,
                        value,
                    ) =>
            {
                // Window declarations retain the original value, including the
                // width at which a nested integer operation can fail.
                super::value_conversion::cast_with_trino_mode(
                    arg,
                    value.clone(),
                    novarocks_scalar_types::TrinoCastMode::Implicit,
                    span,
                    finalizer,
                    constant_policy,
                )
            }
            novarocks_functions::FunctionArgumentType::Value(value) => {
                coerce_selected_function_argument(finalizer, arg, value, constant_policy, span)
            }
            novarocks_functions::FunctionArgumentType::CandidateGroup { .. } => Err(
                AnalyzeError::internal("ordinary syntax selected a grouped IN argument"),
            ),
            novarocks_functions::FunctionArgumentType::Lambda { .. } => {
                Err(AnalyzeError::type_mismatch(
                    format!(
                        "window function `{name}` selected a lambda target for a value argument"
                    ),
                    span,
                ))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    let arguments = make_arguments(&args)?;
    let exact = function_catalog
        .finish_window_binding(&binding, &arguments, control)
        .map_err(|error| AnalyzeError::function_binding(error).at_type_mismatch(span))?;
    if !rebound_call_matches_observed(&binding, &exact, &args, control)? {
        return Err(AnalyzeError::type_mismatch(
            format!("window function `{name}` changed selected identity after argument coercion"),
            span,
        ));
    }
    Ok((args, finalizer.finish(exact, name, span)?))
}

#[cfg(test)]
pub(super) fn bind_scalar_function_call_with_catalog(
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    name: &str,
    args: Vec<TypedExpr>,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<BoundScalarCall, AnalyzeError> {
    let finalizer =
        super::BindingFinalizer::ordinary(function_catalog, decimal_overflow_policy, control);
    super::expression_typing::type_scalar_call_with_finalizer(
        &finalizer,
        NodeShape::CatalogCall {
            name,
            expected_result: None,
        },
        args,
        &[],
        constant_policy,
        novarocks_sql_parser::SYNTHETIC,
    )
}

#[cfg(test)]
pub(super) fn resolve_aggregate_function_call(
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    name: &str,
    args: &[TypedExpr],
    span: Span,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::binding::SqlFunctionBinding, AnalyzeError> {
    let finalizer =
        super::BindingFinalizer::ordinary(function_catalog, decimal_overflow_policy, control);
    resolve_aggregate_function_call_with_order(
        &finalizer,
        name,
        false,
        args,
        |_| Ok(Vec::new()),
        constant_policy,
        super::QueryAnalysisPurpose::Ordinary,
        AggregateCallSite::Group(span),
    )
    .map(|(binding, _)| binding)
}

fn ordered_aggregate_syntax(expression: &ast::Expr) -> Result<String, AnalyzeError> {
    novarocks_sql_parser::printer::print_expression(expression)
        .map_err(|error| AnalyzeError::unsupported_expression(error.to_string(), expression.span()))
}

// Try the most specific applicable signature first. BIGINT can widen to
// REAL and REAL to DOUBLE. Regression widens both coordinates together.
fn statistical_aggregate_target(name: &str, args: &[TypedExpr]) -> Option<DataType> {
    use DataType::{Float32, Float64, Int64};
    use novarocks_scalar_types::{ValueKind, trino_can_coerce_scalar};
    let candidates: &[DataType] = match (name, args.len()) {
        ("geometric_mean", 1) => &[Int64, Float32, Float64],
        (
            "skewness" | "kurtosis" | "variance" | "var_pop" | "var_samp" | "stddev" | "stddev_pop"
            | "stddev_samp",
            1,
        ) => &[Int64, Float64],
        ("regr_slope" | "regr_intercept" | "covar_samp" | "covar_pop" | "corr", 2) => {
            &[Float32, Float64]
        }
        _ => return None,
    };
    candidates
        .iter()
        .find(|&ty| {
            let target = ValueKind::Scalar(ty.clone());
            args.iter()
                .all(|arg| trino_can_coerce_scalar(arg.value_type.value_type().kind(), &target))
        })
        .cloned()
}

fn approximate_aggregate_target(
    name: &str,
    index: usize,
    arity: usize,
    input: &novarocks_scalar_types::FunctionValueType,
) -> Option<DataType> {
    if input.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical {
        return None;
    }
    if matches!(
        name,
        "approx_set" | "numeric_histogram" | "qdigest_agg" | "tdigest_agg"
    ) && !matches!(
        input.value_type().kind(),
        novarocks_scalar_types::ValueKind::Scalar(_)
    ) {
        return None;
    }
    let data_type = input.data_type();
    let small_integer = matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32
    );
    let numeric_or_unknown = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Decimal128(..)
        )
    };
    match (name, index, arity) {
        ("qdigest_agg", 0, 1..=3) | ("qdigest_agg", 1, 2..=3)
            if small_integer || data_type == &DataType::Null =>
        {
            Some(DataType::Int64)
        }
        ("qdigest_agg", 0, 1..=3)
            if matches!(
                data_type,
                DataType::Decimal128(..) | DataType::Decimal256(..)
            ) =>
        {
            Some(DataType::Float32)
        }
        ("numeric_histogram", 0, 2..=3) if small_integer || data_type == &DataType::Null => {
            Some(DataType::Int64)
        }
        ("numeric_histogram", 1, 2..=3)
            if data_type != &DataType::Float32
                && (numeric_or_unknown(data_type)
                    || matches!(data_type, DataType::Decimal256(..))) =>
        {
            Some(DataType::Float32)
        }
        ("numeric_histogram", 2, 3) | ("qdigest_agg", 2, 3) | ("tdigest_agg", 0..=1, 1..=2)
            if numeric_or_unknown(data_type) || matches!(data_type, DataType::Decimal256(..)) =>
        {
            Some(DataType::Float64)
        }
        ("approx_set", 0, 1) if small_integer || data_type == &DataType::Null => {
            Some(DataType::Int64)
        }
        ("approx_set", 0, 1)
            if matches!(
                data_type,
                DataType::Float32 | DataType::Decimal128(..) | DataType::Decimal256(..)
            ) =>
        {
            Some(DataType::Float64)
        }
        ("approx_distinct", 1, 2) if numeric_or_unknown(data_type) => Some(DataType::Float64),
        ("approx_percentile", 0, 2..=4) if small_integer || data_type == &DataType::Null => {
            Some(DataType::Int64)
        }
        ("approx_percentile", 0, 2..=4) if matches!(data_type, DataType::Decimal128(..)) => {
            Some(DataType::Float64)
        }
        ("approx_percentile", 1..=3, 2..=4) if numeric_or_unknown(data_type) => {
            Some(DataType::Float64)
        }
        ("approx_percentile", 1..=2, 2..=3) if index + 1 == arity => {
            if let DataType::List(item) = data_type
                && numeric_or_unknown(item.data_type())
            {
                return Some(DataType::List(std::sync::Arc::new(
                    arrow::datatypes::Field::new("item", DataType::Float64, item.is_nullable()),
                )));
            }
            None
        }
        ("approx_most_frequent", _, 3) if small_integer || data_type == &DataType::Null => {
            Some(DataType::Int64)
        }
        _ => None,
    }
}

pub(super) enum AggregateCallSite {
    Group(Span),
    Window(Span),
}

pub(super) fn resolve_aggregate_function_call_with_order(
    finalizer: &super::BindingFinalizer<'_>,
    name: &str,
    distinct: bool,
    args: &[TypedExpr],
    analyze_order: impl FnOnce(bool) -> Result<Vec<SortItem>, AnalyzeError>,
    constant_policy: novarocks_functions::ConstantValidation,
    purpose: super::QueryAnalysisPurpose,
    site: AggregateCallSite,
) -> Result<(crate::binding::SqlFunctionBinding, Vec<SortItem>), AnalyzeError> {
    let (window, span) = match site {
        AggregateCallSite::Window(span) => (true, span),
        AggregateCallSite::Group(span) => (false, span),
    };
    let map_error = |error: novarocks_functions::FunctionBindingError| {
        if let novarocks_functions::FunctionBindingError::Control(error) = error {
            return AnalyzeError::control(error);
        }
        if matches!(
            error,
            novarocks_functions::FunctionBindingError::UnavailableImplementation(_)
                | novarocks_functions::FunctionBindingError::ValueType(
                    novarocks_scalar_types::ValueTypeError::TooDeep
                )
        ) {
            return AnalyzeError::function_binding(error).at_type_mismatch(span);
        }
        if purpose.is_mv_definition()
            && args.is_empty()
            && matches!(name, "avg" | "min")
            && matches!(
                error,
                novarocks_functions::FunctionBindingError::NoMatchingOverload
            )
        {
            return AnalyzeError::unknown_function(
                format!("Unexpected parameters () for function {name}"),
                span,
            );
        }
        let arg_types = args
            .iter()
            .map(|arg| arg.value_type.data_type())
            .collect::<Vec<_>>();
        let message = format!("cannot bind aggregate `{name}` for {arg_types:?}: {error}");
        if error == novarocks_functions::FunctionBindingError::NoMatchingOverload {
            AnalyzeError::unknown_function(message, span)
        } else {
            AnalyzeError::type_mismatch(message, span)
        }
    };
    let mut arguments = Vec::with_capacity(args.len());
    crate::functions::extend_aggregate_arguments(
        &mut arguments,
        args.iter(),
        constant_policy,
        finalizer.control,
    )
    .map_err(map_error)?;
    let logical = match crate::functions::select_sql_aggregate(
        finalizer.catalog,
        name,
        distinct,
        window,
        novarocks_functions::FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: args.len(),
            expected_result_type: None,
        },
        finalizer.control,
    ) {
        Ok(logical) => logical,
        Err(error @ novarocks_functions::FunctionBindingError::UnavailableImplementation(_))
            if name == "make_set_digest" =>
        {
            // The generic signature accepts this type. Its ORDER BY expressions
            // are still subject to name resolution and DISTINCT constraints.
            analyze_order(true)?;
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::FunctionImplementationMissing,
                format!("Unsupported type parameters for make_set_digest: {error}"),
                span,
            ));
        }
        Err(error) => return Err(map_error(error)),
    };
    let ignores_order = logical
        .aggregate_semantics()
        .is_some_and(novarocks_functions::AggregateSemantics::ignores_input_order);
    let mut order = analyze_order(ignores_order)?;
    // The public overload determines comparability. Resolve even a discarded
    // ordering expression before diagnosing an invalid DISTINCT domain.
    if window
        && distinct
        && let Some(leaf) = logical
            .selected
            .argument_types
            .iter()
            .find_map(|arg| match arg {
                novarocks_functions::FunctionArgumentType::Value(ty) => {
                    ty.value_type().non_comparable_leaf()
                }
                _ => None,
            })
    {
        return Err(AnalyzeError::type_mismatch(
            format!("DISTINCT requires comparable arguments, but {leaf} is not comparable"),
            span,
        ));
    }
    // A window's order expressions still contribute to grouping, even
    // when the selected aggregate needs no physical sorting channels.
    if ignores_order && !window {
        order.clear();
    }
    if !ignores_order && !order.is_empty() {
        crate::functions::extend_aggregate_arguments(
            &mut arguments,
            order.iter().map(|item| &item.expr),
            constant_policy,
            finalizer.control,
        )
        .map_err(map_error)?;
    }
    let binding = crate::functions::finish_sql_aggregate(
        finalizer.catalog,
        logical,
        distinct,
        window,
        &arguments,
        finalizer.control,
    )
    .map_err(map_error)?;
    Ok((finalizer.finish(binding, name, span)?, order))
}

fn analyzer_aggregate_alias(name: &str) -> Option<&'static str> {
    match name {
        "every" => Some("bool_and"),
        _ => None,
    }
}

pub(super) fn incompatible_complex_compare(left: &DataType, right: &DataType) -> Option<String> {
    fn is_complex(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) | DataType::Struct(_)
        )
    }
    // NULL on either side is always comparable to anything — `x = NULL`
    // and `x = some_complex_literal` containing NULLs are both valid SQL.
    if matches!(left, DataType::Null) || matches!(right, DataType::Null) {
        return None;
    }
    // Defer to the existing coercion path when *both* sides are scalar.
    // When even one side is complex we want to validate the shape — the
    // mismatch surfaces below via `outer_kind` and the recursive check.
    if !is_complex(left) && !is_complex(right) {
        return None;
    }
    // Outer-container kind mismatch (e.g. ARRAY = MAP) is always an error.
    let outer_kind = |dt: &DataType| match dt {
        DataType::List(_) | DataType::LargeList(_) => "ARRAY",
        DataType::Map(_, _) => "MAP",
        DataType::Struct(_) => "STRUCT",
        _ => "",
    };
    if outer_kind(left) != outer_kind(right) {
        return Some(format!("{:?} and {:?}", left, right));
    }
    // Same outer kind — recurse into the element / entry / field types and
    // report incompatibility when the inner shapes diverge in a way that
    // can't be widened. We use `is_complex && outer_kind_mismatch` as the
    // disqualifying signal; pairs of incompatible scalars (e.g. Int32 vs
    // Utf8) are left to the existing CAST kernel.
    match (left, right) {
        (DataType::List(l), DataType::List(r))
        | (DataType::LargeList(l), DataType::LargeList(r)) => {
            incompatible_complex_compare(l.data_type(), r.data_type())
                .map(|inner| format!("ARRAY of incompatible elements ({inner})"))
        }
        (DataType::Map(l, _), DataType::Map(r, _)) => {
            let (DataType::Struct(lf), DataType::Struct(rf)) = (l.data_type(), r.data_type())
            else {
                return None;
            };
            if lf.len() != 2 || rf.len() != 2 {
                return None;
            }
            incompatible_complex_compare(lf[0].data_type(), rf[0].data_type())
                .or_else(|| incompatible_complex_compare(lf[1].data_type(), rf[1].data_type()))
                .map(|inner| format!("MAP entries with incompatible shape ({inner})"))
        }
        (DataType::Struct(lf), DataType::Struct(rf)) => {
            if lf.len() != rf.len() {
                return Some(format!(
                    "STRUCT with different field counts ({} vs {})",
                    lf.len(),
                    rf.len()
                ));
            }
            for (a, b) in lf.iter().zip(rf.iter()) {
                if let Some(inner) = incompatible_complex_compare(a.data_type(), b.data_type()) {
                    return Some(format!("STRUCT field `{}` ({inner})", a.name()));
                }
            }
            None
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests;

/// Project one complete child and its exact physical layout through the same
/// pure SQL construction body and the original cancellation/deadline observer.
#[cfg(test)]
fn container_child_value_type_observed(
    source: &novarocks_scalar_types::FunctionValueType,
    index: usize,
    control: &crate::compiler::SqlCompileControl,
) -> Result<novarocks_scalar_types::FunctionValueType, AnalyzeError> {
    use novarocks_scalar_types::{
        CompileCheckpoints, CompilePhase, TypedValueBinding, ValueLayout,
    };
    enum Error {
        Type(novarocks_scalar_types::ExecutionValueTypeError),
        Wrapper(novarocks_scalar_types::ValueTypeError),
        Control(novarocks_scalar_types::CompileControlError),
    }
    impl From<novarocks_scalar_types::ExecutionValueTypeError> for Error {
        fn from(error: novarocks_scalar_types::ExecutionValueTypeError) -> Self {
            Self::Type(error)
        }
    }
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)
        .map_err(AnalyzeError::control)?;
    let child = source
        .typed_binding()
        .borrowed()
        .child_at(index)
        .ok_or_else(|| {
            AnalyzeError::internal("container source lacks its complete child binding")
        })?;
    work.step().map_err(AnalyzeError::control)?;
    work.flush().map_err(AnalyzeError::control)?;
    let storage = source.typed_binding().layout().storage_lifetime();
    let carrier = child.data_type().clone();
    let value = child.value_type().clone();
    let result = (|| {
        let mut observe = |units| {
            for _ in 0..units {
                work.step().map_err(Error::Control)?;
            }
            work.flush().map_err(Error::Control)
        };
        let layout =
            ValueLayout::try_from_normalized_arrow_observed(carrier, storage, &mut observe)?;
        let binding = TypedValueBinding::try_new_observed(value, layout, &mut observe)?;
        novarocks_scalar_types::FunctionValueType::try_from_typed_binding(binding)
            .map_err(Error::Wrapper)
    })();
    if let Err(Error::Control(error)) = &result {
        return Err(AnalyzeError::control(error.clone()));
    }
    work.finish().map_err(AnalyzeError::control)?;
    result.map_err(|error| match error {
        Error::Type(error) => AnalyzeError::internal(error.to_string()),
        Error::Wrapper(error) => AnalyzeError::internal(error.to_string()),
        Error::Control(error) => AnalyzeError::control(error),
    })
}
