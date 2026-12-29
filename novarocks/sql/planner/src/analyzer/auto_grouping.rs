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

//! `GROUP BY AUTO`: the outputs of a SELECT that do not aggregate are its
//! grouping keys. They become ordinary keys here, so nothing after analysis
//! knows that they were derived.

use novarocks_sql_parser::Span;
use novarocks_sql_parser::ast;

use super::scope::AnalyzerScope;
use super::{
    AnalyzerContext, OutputColumn, ProjectItem, contains_subquery_placeholder, group_key_type_error,
};
use crate::analysis::{ApplyClause, ExprKind, ResolvedSelect, TypedExpr, any_expression};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};

/// The outputs of a SELECT list, their columns and their source ranges.
type SpannedProjection = (Vec<ProjectItem>, Vec<OutputColumn>, Vec<Span>);

/// AUTO is the only grouping element. ALL and DISTINCT cannot change a single
/// grouping set, so either quantifier is accepted.
pub(super) fn is_auto_group_by(group_by: &Option<ast::GroupBy>) -> bool {
    group_by.as_ref().is_some_and(|group_by| {
        matches!(
            group_by.elements.as_slice(),
            [ast::GroupingElement::Auto(_)]
        )
    })
}

impl AnalyzerContext<'_> {
    /// Analyze the SELECT list and keep the source range of every output. A
    /// star gives its own range to each column that it expands to.
    pub(super) fn analyze_spanned_projection(
        &self,
        items: &[ast::SelectItem],
        analyze: impl Fn(
            &[ast::SelectItem],
        ) -> Result<(Vec<ProjectItem>, Vec<OutputColumn>), AnalyzeError>,
    ) -> Result<SpannedProjection, AnalyzeError> {
        let mut projection = Vec::with_capacity(items.len());
        let mut output_columns = Vec::with_capacity(items.len());
        let mut spans = Vec::with_capacity(items.len());
        for item in items {
            let (mut outputs, mut columns) = analyze(std::slice::from_ref(item))?;
            spans.resize(spans.len() + outputs.len(), item.span());
            projection.append(&mut outputs);
            output_columns.append(&mut columns);
        }
        Ok((projection, output_columns, spans))
    }

    /// The keys of `GROUP BY AUTO` in output order. An output that aggregates
    /// adds no key, and neither do the columns that it reads. Columns of an
    /// enclosing query hold one value for all rows and need no key.
    pub(super) fn derive_auto_group_keys(
        &self,
        projection: &[ProjectItem],
        spans: &[Span],
        outer: Option<&AnalyzerScope>,
    ) -> Result<Vec<TypedExpr>, AnalyzeError> {
        let state = self.grouping_scope.borrow().clone().expect("SELECT scope");
        let grouping_calls: Vec<Span> = state
            .calls
            .borrow()
            .iter()
            .map(|call| call.syntax.as_ref().span())
            .collect();
        let mut keys = Vec::new();
        for (item, span) in projection.iter().zip(spans) {
            self.check_control()?;
            if any_expression(&item.expr, &|expr| {
                matches!(expr.kind, ExprKind::AggregateCall { .. })
            }) {
                continue;
            }
            if any_expression(&item.expr, &|expr| {
                matches!(expr.kind, ExprKind::WindowCall { .. })
            }) || grouping_calls
                .iter()
                .any(|call| span.start() <= call.start() && call.end() <= span.end())
            {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::ExpressionNotScalar,
                    "GROUP BY clause cannot contain window functions or grouping operations",
                    *span,
                ));
            }
            if contains_subquery_placeholder(&item.expr) {
                return Err(AnalyzeError::unsupported_query_shape(
                    "subquery is not supported in GROUP BY",
                    *span,
                ));
            }
            if let Some(error) = group_key_type_error(keys.len(), &item.expr.value_type, *span) {
                return Err(error);
            }
            keys.push(item.expr.clone());
        }

        let mut grouped = keys.clone();
        for (field, _) in outer.iter().flat_map(|scope| scope.policy_fields()) {
            grouped.push(TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: field.column_id,
                    qualifier: None,
                    column: field.name,
                },
                value_type: field.value_type,
            });
        }
        *state.auto_keys.borrow_mut() = Some(grouped);
        for (item, span) in projection.iter().zip(spans) {
            self.check_auto_grouped(&item.expr, *span)?;
        }
        Ok(keys)
    }

    /// An expression after grouping reads only keys and aggregates. Derived
    /// keys must not grow to cover a column that a later clause names.
    pub(super) fn check_auto_grouped(
        &self,
        expr: &TypedExpr,
        span: Span,
    ) -> Result<(), AnalyzeError> {
        let Some(keys) = self.auto_grouped_inputs() else {
            return Ok(());
        };
        self.check_grouped_window_inputs(expr, &keys, span, true)
    }

    /// The same rule for what a subquery after grouping reads from this SELECT.
    pub(super) fn check_auto_grouped_subqueries(
        &self,
        select: &ResolvedSelect,
        span: Span,
    ) -> Result<(), AnalyzeError> {
        let Some(keys) = self.auto_grouped_inputs() else {
            return Ok(());
        };
        let scalar = select.apply_specs.iter().map(|spec| {
            (
                spec.clause,
                spec.mark_probe.as_ref(),
                &spec.correlation_column_ids,
            )
        });
        let predicate = select.predicate_apply_specs.iter().map(|spec| {
            (
                spec.clause,
                spec.in_lhs.as_ref(),
                &spec.correlation_column_ids,
            )
        });
        for (clause, probe, correlated) in scalar.chain(predicate) {
            if !matches!(clause, ApplyClause::Having | ApplyClause::Projection) {
                continue;
            }
            if let Some(probe) = probe {
                self.check_grouped_window_inputs(probe, &keys, span, true)?;
            }
            for id in correlated {
                self.check_control()?;
                if !keys.iter().any(|key| {
                    matches!(&key.kind, ExprKind::ColumnRef { column_id, .. } if column_id == id)
                }) {
                    return Err(AnalyzeError::at(
                        AnalyzeErrorKind::ExpressionNotAggregate,
                        "A subquery reads a column that does not appear in GROUP BY clause",
                        span,
                    ));
                }
            }
        }
        Ok(())
    }

    fn auto_grouped_inputs(&self) -> Option<Vec<TypedExpr>> {
        self.grouping_scope
            .borrow()
            .as_ref()
            .and_then(|state| state.auto_keys.borrow().clone())
    }
}
