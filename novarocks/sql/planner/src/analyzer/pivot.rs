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

//! PIVOT is one aggregation over its input. Each pivot value makes a copy of
//! the written aggregate call that reads only the rows holding that value.

use std::collections::HashSet;

use novarocks_scalar_types::OperatorFunction;
use novarocks_sql_parser::{Span, ast};

use super::json_path::canonical_name;
use super::resolve_expr::ScalarSite;
use super::resolve_from::RelationAlias;
use super::scope::AnalyzerScope;
use super::{AnalyzerContext, OutputColumn, ProjectItem, semantic_comparison_error};
use crate::analysis::expr_identity::expression_is_deterministic;
use crate::analysis::walk::{Visit, for_each_child_mut, rewrite_expression, walk_expression};
use crate::analysis::{
    AggregateOccurrence, ExprKind, QueryBody, Relation, ResolvedQuery, ResolvedSelect, TypedExpr,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};

mod label;

/// One entry of the IN list.
struct PivotValue {
    name: String,
    /// Whether a row holds this value. It is NULL if either side is.
    matches: TypedExpr,
}

impl AnalyzerContext<'_> {
    // Design: ADR-0441 (docs/adr/ADR-0441-expand-pivot-into-filtered-aggregates.md)
    pub(super) fn analyze_pivot(
        &self,
        node: &ast::Pivot,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        check_shape(node)?;
        // The input does not see the left side of a join.
        let (input, scope) = self.analyze_relation_with_alias(&node.input, None, None)?;
        // Aggregates of an enclosing query must not collect these subqueries.
        let outer = self.collected_subqueries.take();
        let query = self.analyze_pivot_query(node, input, scope);
        self.collected_subqueries.replace(outer);
        self.derived_relation(query?, alias)
    }

    fn analyze_pivot_query(
        &self,
        node: &ast::Pivot,
        input: Relation,
        scope: AnalyzerScope,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let [column] = node.pivot_columns.as_slice() else {
            unreachable!("the shape has one pivot column");
        };
        self.analyze_expr(column, &scope)?;
        let mut values = Vec::with_capacity(node.value_groups.len());
        for group in &node.value_groups {
            self.check_control()?;
            values.push(self.bind_pivot_value(column, group, &scope)?);
        }

        let keys = self.pivot_group_keys(node)?;
        for key in &keys {
            self.check_control()?;
            self.analyze_expr(key, &scope)?;
        }
        for aggregation in &node.aggregations {
            self.check_pivot_aggregation(&aggregation.expression)?;
        }

        // The aggregation as a SELECT without a FROM clause. Ordinals make
        // each key and its output column one expression.
        let select = ast::Select {
            distinct: false,
            projection: keys
                .iter()
                .copied()
                .chain(node.aggregations.iter().map(|item| &item.expression))
                .map(|expression| {
                    ast::SelectItem::SingleColumn(ast::AstBox::new(ast::SingleColumn {
                        expression: expression.clone(),
                        alias: None,
                        span: expression.span(),
                    }))
                })
                .collect::<Vec<_>>()
                .into(),
            from: None,
            selection: None,
            group_by: node.group_by.as_ref().map(|group_by| ast::GroupBy {
                distinct: false,
                elements: vec![ast::GroupingElement::Simple(ast::SimpleGroupBy {
                    columns: (1_i64..)
                        .zip(&keys)
                        .map(|(position, key)| ordinal(position, key.span()))
                        .collect::<Vec<_>>()
                        .into(),
                    span: group_by.span,
                })]
                .into(),
                span: group_by.span,
            }),
            having: None,
            windows: Vec::new().into(),
            modifiers: ast::QueryModifiers::default(),
            span: node.span,
        };
        let (mut body, fields) = self.with_grouping_scope(Some(&select), false, |context| {
            context.analyze_select_after_from(&select, Some(input), scope.clone(), None)
        })?;

        let mut fields = fields.into_iter();
        let mut items = std::mem::take(&mut body.projection).into_iter();
        let mut projection = Vec::new();
        let mut output_columns = Vec::new();
        for ((key, mut item), mut field) in keys.iter().zip(items.by_ref()).zip(fields.by_ref()) {
            field.field_name = field_name(key).map(canonical_name);
            if let Some(name) = &field.field_name {
                item.output_name.clone_from(name);
                field.name.clone_from(name);
            }
            projection.push(item);
            output_columns.push(field);
        }
        self.share_volatile_inputs(&mut body, items.as_mut_slice(), &values)?;
        let slots = items.collect::<Vec<_>>();
        for value in &values {
            for (slot, aggregation) in slots.iter().zip(&node.aggregations) {
                self.check_control()?;
                let mut expr = slot.expr.clone();
                keep_matching_rows(&mut expr, &value.matches);
                let name = match &aggregation.alias {
                    Some(alias) => format!("{}_{}", value.name, canonical_name(alias)),
                    None => value.name.clone(),
                };
                let column_id = self.alloc_column_id(None, name.clone(), expr.value_type.clone());
                let logical = self.logical_output_type(None, &expr, &scope)?;
                self.factory
                    .borrow_mut()
                    .set_logical_type(column_id, logical);
                output_columns.push(OutputColumn {
                    aliased: false,
                    field_name: Some(name.clone()),
                    column_id,
                    name: name.clone(),
                    value_type: expr.value_type.clone(),
                    is_internal: false,
                });
                projection.push(ProjectItem {
                    expr,
                    output_name: name,
                    output_column_id: column_id,
                });
            }
        }
        body.projection = projection;
        Ok(resolved_query(body, output_columns))
    }

    /// A value names one column, so it is the same for every input row.
    fn bind_pivot_value(
        &self,
        column: &ast::Expr,
        group: &ast::PivotValueGroup,
        scope: &AnalyzerScope,
    ) -> Result<PivotValue, AnalyzeError> {
        let [value] = group.values.as_slice() else {
            unreachable!("the shape has one value for its column");
        };
        self.validate_scalar(value, ScalarSite::PivotValue)?;
        let not_constant = |reason: String, span| {
            AnalyzeError::at(
                AnalyzeErrorKind::ExpressionNotConstant,
                format!("PIVOT IN clause must be constant and cannot {reason}"),
                span,
            )
        };
        if let Some(span) = first_subquery(value) {
            return Err(not_constant("contain a subquery".to_owned(), span));
        }
        let typed = self.analyze_expr(value, scope)?;
        let mut reference = None;
        walk_expression(&typed, &mut |expr| match &expr.kind {
            ExprKind::ColumnRef { column, .. } => {
                reference = Some(column.clone());
                Visit::Stop
            }
            _ => Visit::Continue,
        });
        if let Some(name) = reference {
            let span = reference_span(value, &name).unwrap_or(value.span());
            return Err(not_constant(format!("reference a column: {name}"), span));
        }
        if !expression_is_deterministic(&typed, self.control).map_err(semantic_comparison_error)? {
            return Err(not_constant(
                format!("be non-deterministic: {}", pivot_label(value)?),
                value.span(),
            ));
        }
        let matches = self
            .analyze_comparison_predicate(column, OperatorFunction::Equal, value, scope)
            .map_err(|error| match error.kind() {
                AnalyzeErrorKind::TypeMismatch | AnalyzeErrorKind::OperatorNotFound => {
                    AnalyzeError::type_mismatch(
                        format!("Pivot value is not comparable with its column: {error}"),
                        value.span(),
                    )
                }
                _ => error,
            })?;
        Ok(PivotValue {
            name: match &group.alias {
                Some(alias) => canonical_name(alias),
                None => pivot_label(value)?,
            },
            matches,
        })
    }

    /// PIVOT has no SELECT list for an ordinal or AUTO to read.
    fn pivot_group_keys<'n>(
        &self,
        node: &'n ast::Pivot,
    ) -> Result<Vec<&'n ast::Expr>, AnalyzeError> {
        let mut keys = Vec::new();
        for element in node.group_by.iter().flat_map(|clause| &clause.elements) {
            match element {
                ast::GroupingElement::Simple(simple) => keys.extend(&simple.columns),
                ast::GroupingElement::Auto(auto) => {
                    return Err(AnalyzeError::unsupported_expression(
                        "GROUP BY AUTO is not supported in PIVOT",
                        auto.span,
                    ));
                }
                ast::GroupingElement::Sets(_) => unreachable!("the shape has plain keys"),
            }
        }
        for key in &keys {
            if let ast::Expr::Literal(ast::Literal {
                kind: ast::LiteralKind::Long { spelling, .. },
                span,
            }) = key
            {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::InvalidColumnReference,
                    format!("GROUP BY position {spelling} is not in select list"),
                    *span,
                ));
            }
            self.validate_scalar(key, ScalarSite::GroupBy)?;
        }
        Ok(keys)
    }

    fn check_pivot_aggregation(&self, slot: &ast::Expr) -> Result<(), AnalyzeError> {
        self.reject_windows(
            std::iter::once(slot),
            AnalyzeErrorKind::NestedWindow,
            "PIVOT expression cannot contain window functions or row pattern measures",
        )?;
        if let Some(span) = first_grouping_operation(slot) {
            return Err(AnalyzeError::unsupported_expression(
                "PIVOT expression cannot contain grouping operations",
                span,
            ));
        }
        if !self.expr_contains_aggregate(slot) {
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::ExpressionNotAggregate,
                format!(
                    "PIVOT expression must contain an aggregate function: {}",
                    pivot_label(slot)?
                ),
                slot.span(),
            ));
        }
        let direct = matches!(slot, ast::Expr::FunctionCall(call)
            if call.filter.is_none()
                && !call.arguments.iter().any(|argument| self.expr_contains_aggregate(&argument.value)));
        if !direct || first_subquery(slot).is_some() {
            return Err(AnalyzeError::unsupported_expression(
                "PIVOT supports one aggregate call without FILTER or subqueries",
                slot.span(),
            ));
        }
        Ok(())
    }

    /// The copies of a call read one volatile value per input row. Evaluate it
    /// once below the aggregation.
    fn share_volatile_inputs(
        &self,
        body: &mut ResolvedSelect,
        slots: &mut [ProjectItem],
        values: &[PivotValue],
    ) -> Result<(), AnalyzeError> {
        let mut shared = Vec::new();
        let mut failure = None;
        for slot in slots.iter_mut() {
            rewrite_expression(&mut slot.expr, &mut |expr| {
                if !matches!(expr.kind, ExprKind::AggregateCall { .. }) {
                    return true;
                }
                for_each_child_mut(expr, &mut |input| {
                    // A lambda is part of the call, not a value of the row.
                    if matches!(
                        input.kind,
                        ExprKind::Lambda { .. } | ExprKind::LambdaFunction { .. }
                    ) {
                        return;
                    }
                    match expression_is_deterministic(input, self.control) {
                        Ok(true) => {}
                        Ok(false) => {
                            let name = format!("pivot_input_{}", shared.len());
                            let column_id =
                                self.alloc_column_id(None, name.clone(), input.value_type.clone());
                            let read = TypedExpr {
                                value_type: input.value_type.clone(),
                                kind: ExprKind::ColumnRef {
                                    column_id,
                                    qualifier: None,
                                    column: name.clone(),
                                },
                            };
                            shared.push(ProjectItem {
                                expr: std::mem::replace(input, read),
                                output_name: name,
                                output_column_id: column_id,
                            });
                        }
                        Err(error) => failure = Some(semantic_comparison_error(error)),
                    }
                });
                false
            });
        }
        if let Some(error) = failure {
            return Err(error);
        }
        if shared.is_empty() {
            return Ok(());
        }
        let mut projected = shared
            .iter()
            .map(|item| item.output_column_id)
            .collect::<HashSet<_>>();
        let mut projection = shared;
        for expr in body
            .group_by
            .iter()
            .chain(slots.iter().map(|slot| &slot.expr))
            .chain(values.iter().map(|value| &value.matches))
        {
            self.check_control()?;
            walk_expression(expr, &mut |expr| {
                if let ExprKind::ColumnRef {
                    column_id, column, ..
                } = &expr.kind
                    && projected.insert(*column_id)
                {
                    projection.push(ProjectItem {
                        expr: expr.clone(),
                        output_name: column.clone(),
                        output_column_id: *column_id,
                    });
                }
                Visit::Continue
            });
        }
        let output_columns = projection
            .iter()
            .map(|item| OutputColumn {
                aliased: false,
                field_name: Some(item.output_name.clone()),
                column_id: item.output_column_id,
                name: item.output_name.clone(),
                value_type: item.expr.value_type.clone(),
                is_internal: false,
            })
            .collect::<Vec<_>>();
        let inner = ResolvedSelect {
            from: body.from.take(),
            filter: None,
            group_by: Vec::new(),
            having: None,
            projection,
            has_aggregation: false,
            distinct: false,
            repeat: None,
            apply_specs: Vec::new().into(),
            predicate_apply_specs: Vec::new().into(),
        };
        body.from = Some(
            self.derived_relation(resolved_query(inner, output_columns), None)?
                .0,
        );
        Ok(())
    }
}

/// Later forms of PIVOT are rejected as a whole.
fn check_shape(node: &ast::Pivot) -> Result<(), AnalyzeError> {
    let columns = node.pivot_columns.len();
    for group in &node.value_groups {
        let values = group.values.len();
        if values != columns {
            return Err(AnalyzeError::invalid_argument(
                format!(
                    "Number of pivot values ({values}) does not match number of pivot columns ({columns})"
                ),
                group.span,
            ));
        }
    }
    if node.aggregations.len() > 1
        && let Some(unnamed) = node.aggregations.iter().find(|item| item.alias.is_none())
    {
        return Err(AnalyzeError::at(
            AnalyzeErrorKind::MissingColumnAliases,
            "PIVOT with multiple aggregations requires an alias on each aggregation",
            unnamed.span,
        ));
    }
    let unsupported = |what, span| {
        Err(AnalyzeError::unsupported_expression(
            format!("PIVOT with {what} is not supported"),
            span,
        ))
    };
    if columns != 1 {
        return unsupported("several pivot columns", node.span);
    }
    if let Some(second) = node.aggregations.get(1) {
        return unsupported("several aggregations", second.span);
    }
    for element in node.group_by.iter().flat_map(|clause| &clause.elements) {
        if let ast::GroupingElement::Sets(sets) = element {
            return unsupported("grouping sets", sets.span);
        }
    }
    Ok(())
}

fn ordinal(position: i64, span: Span) -> ast::Expr {
    ast::Expr::Literal(ast::Literal {
        kind: ast::LiteralKind::Long {
            spelling: position.to_string(),
            parsed_value: position,
        },
        span,
    })
}

/// The column that a plain name reads, which also names the output.
fn field_name(key: &ast::Expr) -> Option<&ast::Ident> {
    match key {
        ast::Expr::Identifier(name) => Some(name),
        ast::Expr::Dereference(node) => node.field.as_ref(),
        _ => None,
    }
}

fn keep_matching_rows(slot: &mut TypedExpr, matches: &TypedExpr) {
    rewrite_expression(slot, &mut |expr| {
        let ExprKind::AggregateCall {
            occurrence, filter, ..
        } = &mut expr.kind
        else {
            return true;
        };
        *occurrence = AggregateOccurrence::new();
        *filter = Some(ast::AstBox::new(matches.clone()));
        false
    });
}

fn resolved_query(select: ResolvedSelect, output_columns: Vec<OutputColumn>) -> ResolvedQuery {
    ResolvedQuery {
        body: QueryBody::Select(select),
        order_by: Vec::new(),
        limit: None,
        with_ties: false,
        offset: None,
        output_columns,
        local_cte_ids: Vec::new(),
    }
}

fn pivot_label(value: &ast::Expr) -> Result<String, AnalyzeError> {
    label::label(value)
        .map_err(|error| AnalyzeError::unsupported_expression(error.to_string(), value.span()))
}

/// The first matching expression outside nested queries, in source order.
fn find(expression: &ast::Expr, matches: impl Fn(&ast::Expr) -> bool) -> Option<Span> {
    struct Find<F> {
        matches: F,
        found: Option<Span>,
    }
    impl<F: Fn(&ast::Expr) -> bool> ast::Visit for Find<F> {
        fn visit_query(&mut self, _: &ast::Query) {}

        #[recursive::recursive]
        fn visit_expr(&mut self, expression: &ast::Expr) {
            if self.found.is_some() {
                return;
            }
            if (self.matches)(expression) {
                self.found = Some(expression.span());
            } else {
                ast::walk_expr(self, expression);
            }
        }
    }
    let mut find = Find {
        matches,
        found: None,
    };
    ast::Visit::visit_expr(&mut find, expression);
    find.found
}

fn first_subquery(expression: &ast::Expr) -> Option<Span> {
    find(expression, |expr| matches!(expr, ast::Expr::Subquery(_)))
}

fn first_grouping_operation(expression: &ast::Expr) -> Option<Span> {
    find(expression, |expr| match expr {
        ast::Expr::GroupingOperation(_) => true,
        ast::Expr::FunctionCall(call) => matches!(call.name.parts.as_slice(),
            [name] if name.value.eq_ignore_ascii_case("grouping")),
        _ => false,
    })
}

fn reference_span(expression: &ast::Expr, column: &str) -> Option<Span> {
    find(expression, |expr| {
        field_name(expr).is_some_and(|name| name.value.eq_ignore_ascii_case(column))
    })
}
