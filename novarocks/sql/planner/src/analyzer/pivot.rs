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
//! the written aggregate calls that reads only the rows holding that value.

use std::collections::{HashMap, HashSet};

use arrow::datatypes::DataType;
use novarocks_scalar_types::{FunctionValueType, OperatorFunction};
use novarocks_sql_parser::{Span, ast};

use super::grouping_sets::{GroupingKey, GroupingSpec};
use super::json_path::canonical_name;
use super::resolve_expr::ScalarSite;
use super::resolve_from::RelationAlias;
use super::scope::AnalyzerScope;
use super::{
    AnalyzerContext, OutputColumn, ProjectItem, contains_subquery_placeholder,
    semantic_comparison_error, simple_group_by_expressions, sync_output_columns_from_projection,
};
use crate::analysis::expr_identity::expression_is_deterministic;
use crate::analysis::walk::{Visit, for_each_child_mut, rewrite_expression, walk_expression};
use crate::analysis::{
    AggregateOccurrence, ExprKind, QueryBody, Relation, ResolvedQuery, ResolvedSelect, TypedExpr,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::common::BooleanOp;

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
        for column in &node.pivot_columns {
            self.analyze_expr(column, &scope)?;
        }
        let mut values = Vec::with_capacity(node.value_groups.len());
        for group in &node.value_groups {
            self.check_control()?;
            values.push(self.bind_pivot_value(&node.pivot_columns, group, &scope)?);
        }

        let keys = self.pivot_group_keys(node)?;
        for key in &keys {
            self.check_control()?;
            self.analyze_expr(key, &scope)?;
        }
        for aggregation in &node.aggregations {
            self.check_pivot_aggregation(&aggregation.expression)?;
        }

        let select = pivot_select(node, &keys);
        let (mut body, fields) = self.with_grouping_scope(Some(&select), false, |context| {
            context.project_aggregate_inputs();
            let grouping = GroupingSpec::from_clause(&select.group_by)?;
            let (mut body, mut fields) =
                context.analyze_select_clauses(&select, Some(input), &scope, grouping.as_ref())?;
            context.compute_inputs_once(&mut body, node, &values, &scope)?;
            if grouping.is_some() {
                context.finish_grouping_sets(&mut body, &mut fields)?;
            }
            Ok((body, fields))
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

    /// Bind one entry of the IN list, in the order of the pivot columns.
    fn bind_pivot_value(
        &self,
        columns: &[ast::Expr],
        group: &ast::PivotValueGroup,
        scope: &AnalyzerScope,
    ) -> Result<PivotValue, AnalyzeError> {
        let matches = columns
            .iter()
            .zip(&group.values)
            .map(|(column, value)| self.match_pivot_value(column, value, scope))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .reduce(both)
            .expect("PIVOT has a column");
        let name = match &group.alias {
            Some(alias) => canonical_name(alias),
            None => group
                .values
                .iter()
                .map(expression_text)
                .collect::<Result<Vec<_>, _>>()?
                .join("_"),
        };
        Ok(PivotValue { name, matches })
    }

    /// A value names one column, so it is the same for every input row.
    fn match_pivot_value(
        &self,
        column: &ast::Expr,
        value: &ast::Expr,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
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
                format!("be non-deterministic: {}", expression_text(value)?),
                value.span(),
            ));
        }
        self.analyze_comparison_predicate(column, OperatorFunction::Equal, value, scope)
            .map_err(|error| match error.kind() {
                AnalyzeErrorKind::TypeMismatch | AnalyzeErrorKind::OperatorNotFound => {
                    AnalyzeError::type_mismatch(
                        format!("Pivot value is not comparable with its column: {error}"),
                        value.span(),
                    )
                }
                _ => error,
            })
    }

    /// The written keys, which are also the first output columns. PIVOT has no
    /// SELECT list for an ordinal or AUTO to read.
    fn pivot_group_keys<'n>(
        &self,
        node: &'n ast::Pivot,
    ) -> Result<Vec<&'n ast::Expr>, AnalyzeError> {
        for element in node.group_by.iter().flat_map(|clause| &clause.elements) {
            if let ast::GroupingElement::Auto(auto) = element {
                return Err(AnalyzeError::unsupported_expression(
                    "GROUP BY AUTO is not supported in PIVOT",
                    auto.span,
                ));
            }
        }
        let keys = match GroupingSpec::from_clause(&node.group_by)? {
            Some(spec) => {
                spec.check_count()?;
                spec.keys
            }
            None => simple_group_by_expressions(&node.group_by)
                .unwrap_or_default()
                .into_iter()
                .map(|syntax| GroupingKey {
                    syntax,
                    column_only: false,
                })
                .collect(),
        };
        let mut syntaxes = Vec::with_capacity(keys.len());
        for GroupingKey {
            syntax,
            column_only,
        } in keys
        {
            if !column_only
                && let ast::Expr::Literal(ast::Literal {
                    kind: ast::LiteralKind::Long { spelling, .. },
                    span,
                }) = syntax
            {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::InvalidColumnReference,
                    format!("GROUP BY position {spelling} is not in select list"),
                    *span,
                ));
            }
            self.validate_scalar(syntax, ScalarSite::GroupBy)?;
            if let Some(span) = first_subquery(syntax) {
                return Err(AnalyzeError::unsupported_query_shape(
                    "subquery is not supported in GROUP BY",
                    span,
                ));
            }
            syntaxes.push(syntax);
        }
        Ok(syntaxes)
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
                    expression_text(slot)?
                ),
                slot.span(),
            ));
        }
        // A subquery beside the calls would need a copy for each value.
        let beside = find(slot, |expr| match expr {
            ast::Expr::FunctionCall(call) if self.is_aggregate_call(call) => Visit::SkipChildren,
            expr => stop_at(matches!(expr, ast::Expr::Subquery(_))),
        });
        if let Some(span) = beside {
            return Err(AnalyzeError::unsupported_expression(
                "PIVOT expression cannot contain a subquery outside an aggregate function",
                span,
            ));
        }
        Ok(())
    }

    // Design: ADR-0442 (docs/adr/ADR-0442-share-pivot-inputs-below-the-aggregation.md)
    /// The copies of a call read the same inputs. Evaluate a subquery and a
    /// volatile value once for each row, below the aggregation.
    fn compute_inputs_once(
        &self,
        body: &mut ResolvedSelect,
        node: &ast::Pivot,
        values: &[PivotValue],
        scope: &AnalyzerScope,
    ) -> Result<(), AnalyzeError> {
        let mut shared = Vec::new();
        let mut failure = None;
        let keys = body.projection.len() - node.aggregations.len();
        let slots = body.projection[keys..].iter_mut();
        for (slot, aggregation) in slots.zip(&node.aggregations) {
            rewrite_expression(&mut slot.expr, &mut |expr| {
                if !matches!(expr.kind, ExprKind::AggregateCall { .. }) {
                    return true;
                }
                for_each_child_mut(expr, &mut |input| {
                    let subquery = contains_subquery_placeholder(input);
                    // A lambda is part of the call, not a value of the row.
                    if matches!(
                        input.kind,
                        ExprKind::Lambda { .. } | ExprKind::LambdaFunction { .. }
                    ) {
                        if subquery {
                            failure = Some(AnalyzeError::unsupported_query_shape(
                                "Lambda expression cannot contain subqueries",
                                aggregation.span,
                            ));
                        }
                        return;
                    }
                    let once = subquery
                        || match expression_is_deterministic(input, self.control) {
                            Ok(deterministic) => !deterministic,
                            Err(error) => {
                                failure = Some(semantic_comparison_error(error));
                                return;
                            }
                        };
                    if !once {
                        return;
                    }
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
        let shared_count = shared.len();
        let mut projection = shared;
        for expr in body
            .group_by
            .iter()
            .chain(body.projection.iter().map(|item| &item.expr))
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
        let mut output_columns = projection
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
        let mut inner = ResolvedSelect {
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
        self.rewrite_subqueries(&mut inner, &mut scope.clone())?;
        sync_output_columns_from_projection(&mut output_columns, &inner.projection);
        // Placing a subquery can settle whether its value is nullable.
        let types = output_columns
            .iter()
            .take(shared_count)
            .map(|column| (column.column_id, column.value_type.clone()))
            .collect::<HashMap<_, _>>();
        for item in &mut body.projection {
            rewrite_expression(&mut item.expr, &mut |expr| {
                if let ExprKind::ColumnRef { column_id, .. } = &expr.kind
                    && let Some(value_type) = types.get(column_id)
                {
                    expr.value_type.clone_from(value_type);
                }
                true
            });
        }
        body.from = Some(
            self.derived_relation(resolved_query(inner, output_columns), None)?
                .0,
        );
        Ok(())
    }
}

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
    Ok(())
}

/// The aggregation as a SELECT without a FROM clause.
fn pivot_select(node: &ast::Pivot, keys: &[&ast::Expr]) -> ast::Select {
    let projection = keys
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
        .collect::<Vec<_>>();
    // Ordinals make a key and its output column one expression. The columns of
    // ROLLUP, CUBE and GROUPING SETS take none, and need none.
    let mut group_by = node.group_by.clone();
    let mut positions = 1_i64..;
    for element in group_by.iter_mut().flat_map(|clause| &mut clause.elements) {
        match element {
            ast::GroupingElement::Simple(simple) => {
                for (key, position) in simple.columns.iter_mut().zip(positions.by_ref()) {
                    *key = ordinal(position, key.span());
                }
            }
            ast::GroupingElement::Sets(sets) => {
                let columns = sets.sets.iter().map(|set| set.len()).sum::<usize>();
                positions.by_ref().take(columns).for_each(drop);
            }
            ast::GroupingElement::Auto(_) => unreachable!("PIVOT rejects GROUP BY AUTO"),
        }
    }
    ast::Select {
        distinct: false,
        projection: projection.into(),
        from: None,
        selection: None,
        group_by,
        having: None,
        windows: Vec::new().into(),
        modifiers: ast::QueryModifiers::default(),
        span: node.span,
    }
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
        // The comparison comes first, so FILTER reads only the matching rows.
        *filter = Some(ast::AstBox::new(match filter.take() {
            Some(written) => both(matches.clone(), written.into_inner()),
            None => matches.clone(),
        }));
        false
    });
}

fn both(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: FunctionValueType::new(
            DataType::Boolean,
            left.value_type.nullable() || right.value_type.nullable(),
        ),
        kind: ExprKind::BooleanConnective {
            left: ast::AstBox::new(left),
            op: BooleanOp::And,
            right: ast::AstBox::new(right),
        },
    }
}

pub(super) fn plain_select(from: Relation, projection: Vec<ProjectItem>) -> ResolvedSelect {
    ResolvedSelect {
        from: Some(from),
        filter: None,
        group_by: Vec::new(),
        having: None,
        projection,
        has_aggregation: false,
        distinct: false,
        repeat: None,
        apply_specs: Vec::new().into(),
        predicate_apply_specs: Vec::new().into(),
    }
}

/// A column of the input as a column of the output.
pub(super) fn passed_through(column: &OutputColumn) -> ProjectItem {
    ProjectItem {
        expr: TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: column.column_id,
                qualifier: None,
                column: column.name.clone(),
            },
            value_type: column.value_type.clone(),
        },
        output_name: column.name.clone(),
        output_column_id: column.column_id,
    }
}

pub(super) fn resolved_query(
    select: ResolvedSelect,
    output_columns: Vec<OutputColumn>,
) -> ResolvedQuery {
    ResolvedQuery {
        body: QueryBody::Select(select),
        order_by: Vec::new(),
        redundant_order_by: false,
        limit: None,
        with_ties: false,
        offset: None,
        output_columns,
        local_cte_ids: Vec::new(),
    }
}

/// The text of an expression in names and messages.
pub(super) fn expression_text(value: &ast::Expr) -> Result<String, AnalyzeError> {
    label::label(value)
        .map_err(|error| AnalyzeError::unsupported_expression(error.to_string(), value.span()))
}

/// The first expression outside nested queries that `visit` stops at, in source
/// order.
fn find(expression: &ast::Expr, visit: impl Fn(&ast::Expr) -> Visit) -> Option<Span> {
    struct Find<F> {
        visit: F,
        found: Option<Span>,
    }
    impl<F: Fn(&ast::Expr) -> Visit> ast::Visit for Find<F> {
        fn visit_query(&mut self, _: &ast::Query) {}

        #[recursive::recursive]
        fn visit_expr(&mut self, expression: &ast::Expr) {
            if self.found.is_some() {
                return;
            }
            match (self.visit)(expression) {
                Visit::Continue => ast::walk_expr(self, expression),
                Visit::SkipChildren => {}
                Visit::Stop => self.found = Some(expression.span()),
            }
        }
    }
    let mut find = Find { visit, found: None };
    ast::Visit::visit_expr(&mut find, expression);
    find.found
}

fn stop_at(found: bool) -> Visit {
    if found { Visit::Stop } else { Visit::Continue }
}

fn first_subquery(expression: &ast::Expr) -> Option<Span> {
    find(expression, |expr| {
        stop_at(matches!(expr, ast::Expr::Subquery(_)))
    })
}

fn first_grouping_operation(expression: &ast::Expr) -> Option<Span> {
    find(expression, |expr| {
        stop_at(match expr {
            ast::Expr::GroupingOperation(_) => true,
            ast::Expr::FunctionCall(call) => matches!(call.name.parts.as_slice(),
                [name] if name.value.eq_ignore_ascii_case("grouping")),
            _ => false,
        })
    })
}

fn reference_span(expression: &ast::Expr, column: &str) -> Option<Span> {
    find(expression, |expr| {
        stop_at(field_name(expr).is_some_and(|name| name.value.eq_ignore_ascii_case(column)))
    })
}
