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

//! Bind NEAREST while the two input scopes and original syntax are available.
//! The right input is independent. Only WHERE and MATCH see the left input.

// Design: ADR-0487 (docs/adr/ADR-0487-rank-nearest-candidates-by-left-occurrence.md)

use super::AnalyzerContext;
use super::resolve_expr::ScalarSite;
use super::resolve_from::{RelationAlias, is_true_literal};
use super::scope::AnalyzerScope;
use crate::analysis::walk::{Visit, try_walk_expression};
use crate::analysis::{
    ExprKind, JoinKind, JoinRelation, NearestSpec, Relation, SubqueryInfo, TypedExpr,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::common::BooleanOp;
use novarocks_sql_parser::{Span, ast};
use std::collections::{HashMap, HashSet};

pub(super) fn right_input(
    relation: &ast::Relation,
) -> Option<(&ast::Nearest, Option<&ast::AliasedRelation>)> {
    let (relation, alias) = match relation {
        ast::Relation::Aliased(alias) => (alias.relation.as_ref(), Some(alias.as_ref())),
        _ => (relation, None),
    };
    match relation {
        ast::Relation::Nearest(node) => Some((node, alias)),
        _ => None,
    }
}

pub(super) fn invalid_position(node: &ast::Nearest) -> AnalyzeError {
    AnalyzeError::unsupported_query_shape(
        "NEAREST is only supported on the right side of CROSS JOIN, INNER JOIN, LEFT JOIN, or an implicit join",
        node.span,
    )
}

pub(super) fn natural_join(join: &ast::Join) -> AnalyzeError {
    AnalyzeError::unsupported_query_shape("Natural join not supported", join.span)
}

fn location(expr: &ast::Expr) -> Span {
    match expr {
        ast::Expr::Predicated(node) => node.predicate.span(),
        _ => expr.span(),
    }
}

fn join_kind(join: &ast::Join, first_left: Option<Span>) -> Result<JoinKind, AnalyzeError> {
    use ast::JoinType::*;
    let name = match join.kind {
        Cross | Implicit => return Ok(JoinKind::Inner),
        Inner => "INNER",
        Left => "LEFT",
        Right => "RIGHT",
        Full => "FULL",
    };
    if matches!(join.kind, Right | Full)
        && let Some(span) = first_left
    {
        return Err(AnalyzeError::at(
            AnalyzeErrorKind::InvalidColumnReference,
            format!("LATERAL reference not allowed in {name} JOIN"),
            span,
        ));
    }
    if matches!(join.criteria, Some(ast::JoinCriteria::Using(_))) {
        return Err(AnalyzeError::unsupported_query_shape(
            "JOIN USING involving NEAREST is not supported",
            join.span,
        ));
    }
    let kind = match join.kind {
        Left => JoinKind::LeftOuter,
        Inner => JoinKind::Inner,
        _ => {
            return Err(AnalyzeError::unsupported_query_shape(
                format!("{name} JOIN involving NEAREST is not supported"),
                join.span,
            ));
        }
    };
    let span = match &join.criteria {
        Some(ast::JoinCriteria::On(on)) if is_true_literal(&on.expression) => return Ok(kind),
        Some(ast::JoinCriteria::On(on)) => location(&on.expression),
        _ => join.span,
    };
    Err(AnalyzeError::unsupported_query_shape(
        format!("{name} JOIN involving NEAREST is only supported with condition ON TRUE"),
        span,
    ))
}

#[derive(Default)]
struct Sources {
    candidate: bool,
    left: bool,
}

struct Inputs<'a> {
    left: &'a AnalyzerScope,
    candidate: &'a AnalyzerScope,
}

impl Inputs<'_> {
    fn check_captures(
        &self,
        occurrences: &[SubqueryInfo],
        clause: &str,
    ) -> Result<(), AnalyzeError> {
        for item in occurrences {
            let captured = |scope: &AnalyzerScope| {
                item.bound
                    .outer_columns
                    .iter()
                    .chain(&item.definition_reads)
                    .any(|id| scope.contains_column_id(*id))
            };
            if captured(self.left) {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::UnsupportedSubquery,
                    format!("Correlated subqueries are not supported in NEAREST {clause} clause"),
                    item.subquery_span,
                ));
            }
            if captured(self.candidate) {
                return Err(AnalyzeError::unsupported_query_shape(
                    "Given correlated subquery is not supported",
                    item.bound.origin,
                ));
            }
        }
        Ok(())
    }

    /// The probe belongs to the operand, unlike the local tables of its
    /// subquery. Follow the original occurrence even when its result is
    /// shared or will be simplified away during placement.
    fn sources<'a>(
        &self,
        context: &AnalyzerContext<'_>,
        operand: &'a TypedExpr,
        probes: &HashMap<usize, &'a TypedExpr>,
    ) -> Result<Sources, AnalyzeError> {
        let mut sources = Sources::default();
        let mut pending = vec![operand];
        let mut followed = HashSet::new();
        while let Some(expr) = pending.pop() {
            try_walk_expression(expr, &mut |node| {
                context.check_control()?;
                match &node.kind {
                    ExprKind::ColumnRef { column_id, .. } => {
                        sources.candidate |= self.candidate.contains_column_id(*column_id);
                        sources.left |= self.left.contains_column_id(*column_id);
                    }
                    ExprKind::SubqueryPlaceholder { id, .. } => {
                        if let Some(&probe) = probes.get(id)
                            && followed.insert(*id)
                        {
                            pending.push(probe);
                        }
                    }
                    _ => {}
                }
                Ok::<_, AnalyzeError>(Visit::Continue)
            })?;
        }
        Ok(sources)
    }
}

impl AnalyzerContext<'_> {
    #[recursive::recursive]
    pub(super) fn analyze_nearest_join(
        &self,
        join: &ast::Join,
        outer_scope: Option<&AnalyzerScope>,
        nearest: &ast::Nearest,
        alias: Option<&ast::AliasedRelation>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        if matches!(join.criteria, Some(ast::JoinCriteria::Natural(_))) {
            return Err(natural_join(join));
        }
        let (left, left_scope) = self.analyze_from_with_outer(&join.left, outer_scope)?;
        if !left_scope.has_fields() {
            return Err(invalid_position(nearest));
        }
        let (right, mut right_scope) = self.analyze_from(&nearest.relation)?;
        let mut scope = right_scope.clone();
        scope.bind_enclosing(&self.with_enclosing(left_scope.clone()));
        let inputs = Inputs {
            left: &left_scope,
            candidate: &right_scope,
        };
        let first = self.collected_subqueries.borrow().len();
        let filter = if let Some(expr) = &nearest.where_clause {
            self.validate_nearest_scalar(expr, ScalarSite::NearestWhere)?;
            let value = self.require_boolean_predicate(
                self.analyze_expr(expr, &scope)?,
                "NEAREST WHERE clause",
                location(expr),
            )?;
            inputs.check_captures(&self.collected_subqueries.borrow()[first..], "WHERE")?;
            Some(value)
        } else {
            None
        };
        let (comparison, mut key, ascending) =
            self.nearest_match(&nearest.match_expression, &scope, &inputs)?;
        let mut condition = match filter {
            Some(filter) => super::subquery::connective(BooleanOp::And, filter, comparison),
            None => comparison,
        };
        let alias = alias.map(RelationAlias::from_node).transpose()?;
        let mut output = right_scope.relation_fields();
        if let Some(alias) = alias {
            if !alias.columns.is_empty() {
                output.retain(|field| !field.is_internal);
                crate::analysis::schema::apply_column_aliases(
                    &mut output,
                    alias.columns,
                    alias.span,
                )?;
                for field in &mut output {
                    field.aliased = true;
                }
            }
            right_scope = self.new_scope();
            right_scope.add_aliased_fields(&alias.name.value, &output);
        }
        let join_type = join_kind(join, scope.first_parent_read())?;
        let subqueries = self.bind_occurrences(first, [&mut condition, &mut key])?;
        if join_type == JoinKind::LeftOuter {
            for field in &mut output {
                field.value_type = field
                    .value_type
                    .with_nullable(true)
                    .expect("validated root NULL contract");
            }
        } else {
            self.factory
                .borrow_mut()
                .access
                .record_reader_filter(&condition);
        }
        let scope = AnalyzerScope::join(left_scope, right_scope, join_type, &[]);
        // No left value is aggregated during nearest matching.
        let bindings = self.bind_decorrelation(nearest.span, &self.new_scope(), &[])?;
        let nearest = NearestSpec {
            key,
            ascending,
            where_present: nearest.where_clause.is_some(),
            bindings,
            alias: alias.map(|alias| alias.name.value.clone()),
            output,
        };
        let relation = Relation::Join(ast::AstBox::new(JoinRelation {
            left,
            right,
            join_type,
            condition: Some(condition),
            subqueries: subqueries.into(),
            nearest: Some(Box::new(nearest)),
            lateral: None,
            using: Vec::new(),
            naa_author: None,
        }));
        Ok((relation, scope))
    }

    fn validate_nearest_scalar(
        &self,
        expr: &ast::Expr,
        site: ScalarSite,
    ) -> Result<(), AnalyzeError> {
        self.validate_scalar(expr, site).map_err(|error| {
            if error.kind() == AnalyzeErrorKind::ExpressionNotScalar {
                AnalyzeError::at(error.kind(), error.message(), location(expr))
            } else {
                error
            }
        })
    }

    fn nearest_match(
        &self,
        expr: &ast::Expr,
        scope: &AnalyzerScope,
        inputs: &Inputs<'_>,
    ) -> Result<(TypedExpr, TypedExpr, bool), AnalyzeError> {
        use ast::ComparisonOperator::*;
        let first = self.collected_subqueries.borrow().len();
        self.validate_nearest_scalar(expr, ScalarSite::NearestMatch)?;
        let (left, comparison) = if let ast::Expr::Predicated(node) = expr
            && let ast::Predicate::Comparison(op) = &node.predicate
        {
            (&node.value, op)
        } else {
            self.require_boolean_predicate(
                self.analyze_expr(expr, scope)?,
                "NEAREST MATCH clause",
                location(expr),
            )?;
            inputs.check_captures(&self.collected_subqueries.borrow()[first..], "MATCH")?;
            return Err(AnalyzeError::unsupported_query_shape(
                "NEAREST MATCH clause must be a comparison expression",
                location(expr),
            ));
        };
        let lhs = self.analyze_expr(left, scope)?;
        let rhs = self.analyze_expr(&comparison.right, scope)?;
        let condition = self.bind_typed_comparison(
            left,
            lhs.clone(),
            novarocks_expression::typing::syntax_comparison(comparison.operator),
            &comparison.right,
            rhs.clone(),
        )?;
        self.admit_expression_binding(&condition, comparison.span)?;
        let occurrences = self.collected_subqueries.borrow();
        let items = &occurrences[first..];
        inputs.check_captures(items, "MATCH")?;
        let probes = items
            .iter()
            .filter_map(|item| item.bound.probe().map(|probe| (item.id, probe)))
            .collect();
        let a = inputs.sources(self, &lhs, &probes)?;
        let b = inputs.sources(self, &rhs, &probes)?;
        if a.candidate == b.candidate {
            return Err(AnalyzeError::unsupported_query_shape(
                "NEAREST MATCH clause must compare one FROM relation expression with one non-FROM expression",
                comparison.span,
            ));
        }
        if (a.candidate && a.left) || (b.candidate && b.left) {
            return Err(AnalyzeError::unsupported_query_shape(
                "NEAREST MATCH clause must keep FROM relation and non-FROM expressions on opposite sides",
                comparison.span,
            ));
        }
        let ascending = match comparison.operator {
            LessThan | LessThanOrEqual => b.candidate,
            GreaterThan | GreaterThanOrEqual => a.candidate,
            Equal | NotEqual => {
                return Err(AnalyzeError::unsupported_query_shape(
                    "NEAREST MATCH clause must use <, <=, >, or >=",
                    comparison.span,
                ));
            }
        };
        Ok((condition, if a.candidate { lhs } else { rhs }, ascending))
    }
}
