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

//! Catalog-independent query admission. Recursive definitions stay in their
//! original syntax until the statement analyzer binds the effective depth.

use novarocks_sql_parser::ast;
use novarocks_sql_parser::{
    Span,
    ast::{Expr, Ident, LiteralKind, Query, Select, SelectItem, SetExpr, SetOperator, Visit},
};

use crate::analysis::cte::RecursiveReferenceSite;
use crate::analyze_error::AnalyzeError;

/// Apply catalog-independent validation and syntax normalization.
pub(crate) fn preanalyze(mut query: Query) -> Result<Query, AnalyzeError> {
    reject_unimplemented_query_syntax(&query)?;
    remove_bare_top_level_dual(&mut query);
    Ok(query)
}

/// Capability rejection precedes catalog discovery and global function lookup.
/// Inline definitions cannot be ignored and rebound as unrelated global calls.
fn reject_unimplemented_query_syntax(query: &Query) -> Result<(), AnalyzeError> {
    #[derive(Default)]
    struct UnsupportedSyntax(Option<AnalyzeError>);
    impl Visit for UnsupportedSyntax {
        fn visit_query(&mut self, query: &Query) {
            if self.0.is_some() {
                return;
            }
            if let Some(function) = query.functions.first() {
                self.0 = Some(AnalyzeError::unsupported_expression(
                    "Inline functions are not supported",
                    function.span,
                ));
            } else {
                if let Some(with) = &query.with
                    && with.recursive
                {
                    for cte in &with.ctes {
                        if let Err(error) = recursive_cte_definition(cte) {
                            self.0 = Some(error);
                            return;
                        }
                    }
                }
                novarocks_sql_parser::ast::walk_query(self, query);
            }
        }
        fn visit_window_frame(&mut self, frame: &novarocks_sql_parser::ast::WindowFrame) {
            if self.0.is_some() {
                return;
            }
            if let Some(reason) = super::resolve_expr::unsupported_window_frame_reason(frame) {
                self.0 = Some(AnalyzeError::unsupported_expression(reason, frame.span));
                return;
            }
            novarocks_sql_parser::ast::walk_window_frame(self, frame);
        }
        fn visit_expr(&mut self, expression: &Expr) {
            if self.0.is_some() {
                return;
            }
            if let Some(reason) = super::unsupported_control_expression_reason(expression) {
                self.0 = Some(AnalyzeError::unsupported_expression(
                    reason,
                    expression.span(),
                ));
                return;
            }
            match expression {
                Expr::Predicated(node) => {
                    if let Some(reason) = super::unsupported_predicate_reason(node) {
                        self.0 = Some(AnalyzeError::unsupported_expression(reason, node.span));
                        return;
                    }
                    self.visit_expr(&node.value);
                    if let novarocks_sql_parser::ast::Predicate::In(predicate) = &node.predicate
                        && let Expr::InList(list) = &predicate.value_list
                    {
                        for value in &list.values {
                            self.visit_expr(value);
                        }
                    } else {
                        novarocks_sql_parser::ast::walk_predicate(self, &node.predicate);
                    }
                }
                Expr::InList(list) => {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "IN lists are only supported as an IN predicate value list",
                        list.span,
                    ));
                }
                _ => novarocks_sql_parser::ast::walk_expr(self, expression),
            }
        }
        fn visit_type_name(&mut self, data_type: &novarocks_sql_parser::ast::TypeName) {
            if self.0.is_some() {
                return;
            }
            match &data_type.kind {
                ast::TypeKind::ExplicitArray(_) => {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "explicit ARRAY lengths are not supported",
                        data_type.span,
                    ));
                }
                _ => novarocks_sql_parser::ast::walk_type_name(self, data_type),
            }
        }
        fn visit_literal(&mut self, literal: &novarocks_sql_parser::ast::Literal) {
            if self.0.is_some() {
                return;
            }
            match &literal.kind {
                LiteralKind::Generic(value) => {
                    let rejected =
                        novarocks_expression::typing::declaration::validate_typed_string_type_name(
                            &value.type_name,
                            literal.span,
                        );
                    if let Err(error) = rejected {
                        self.0 = Some(super::helpers::type_declaration_error(error));
                    }
                }
                _ => novarocks_sql_parser::ast::walk_literal(self, literal),
            }
        }
        fn visit_query_period(&mut self, period: &ast::QueryPeriod) {
            if self.0.is_some() {
                return;
            }
            if period.start.is_some() || period.end.is_none() {
                self.0 = Some(AnalyzeError::unsupported_expression(
                    "query period requires only an end expression",
                    period.span,
                ));
            } else {
                ast::walk_query_period(self, period);
            }
        }
        fn visit_relation(&mut self, relation: &ast::Relation) {
            if self.0.is_some() {
                return;
            }
            match relation {
                ast::Relation::Aliased(node)
                    if node.column_names.as_ref().is_some_and(Vec::is_empty) =>
                {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "empty relation column aliases are not supported",
                        node.span,
                    ))
                }
                ast::Relation::Table(node) if node.branch.is_some() => {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "table branches in FROM are not supported",
                        node.span,
                    ))
                }
                ast::Relation::JsonTable(_) => {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "JSON_TABLE is not supported",
                        relation.span(),
                    ))
                }
                ast::Relation::Sampled(_) => {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "TABLESAMPLE is not supported",
                        relation.span(),
                    ))
                }
                ast::Relation::Pivot(_) => {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "PIVOT is not supported",
                        relation.span(),
                    ))
                }
                ast::Relation::Nearest(_) => {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "NEAREST is not supported",
                        relation.span(),
                    ))
                }
                ast::Relation::PatternRecognition(_) => {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "MATCH_RECOGNIZE is not supported",
                        relation.span(),
                    ))
                }
                ast::Relation::TableFunction(node)
                    if !node.copartitioning.is_empty()
                        || node.arguments.iter().any(|argument| {
                            !matches!(
                                argument.value,
                                ast::TableFunctionArgumentValue::Expression(_)
                            )
                        }) =>
                {
                    self.0 = Some(AnalyzeError::unsupported_expression(
                        "table function argument profile is not supported",
                        node.span,
                    ))
                }
                _ => ast::walk_relation(self, relation),
            }
        }
    }
    let mut visitor = UnsupportedSyntax::default();
    visitor.visit_query(query);
    match visitor.0 {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

pub(in crate::analyzer) struct RecursiveCteDefinition<'a> {
    pub(super) anchor: &'a SetExpr,
    pub(super) steps: Vec<&'a SetExpr>,
    pub(super) references: Vec<RecursiveReferenceSite>,
    pub(super) distinct: bool,
}

pub(crate) fn is_recursive_cte(cte: &ast::Cte) -> Result<bool, AnalyzeError> {
    Ok(recursive_cte_definition(cte)?.is_some())
}

pub(super) fn recursive_cte_definition(
    cte: &ast::Cte,
) -> Result<Option<RecursiveCteDefinition<'_>>, AnalyzeError> {
    let body = cte.query.body.as_ref();
    let name = &cte.name.value;
    let Some(UnionChain {
        distinct,
        mut operands,
        mixed_quantifiers,
    }) = extract_union_chain(body)?
    else {
        return Ok(None);
    };
    if mixed_quantifiers && set_expr_references_table(body, name) {
        return Err(AnalyzeError::unsupported_query_shape(
            "unsupported recursive CTE shape: mixed UNION quantifiers",
            cte.span,
        ));
    }
    let anchor = operands.remove(0);
    if set_expr_references_table(anchor, name) {
        return Err(AnalyzeError::unknown_table(
            format!("unknown table: {}", cte.name.value),
            cte.name.span,
        ));
    }
    let mut visitor = TableReferenceVisitor {
        target: name,
        found: false,
        references: Some(Vec::new()),
    };
    for step in &operands {
        scan_set_expr_for_table_reference(&mut visitor, step);
    }
    if !visitor.found {
        return Ok(None);
    }
    if cte.query.with.is_some() || !cte.query.modifiers.is_empty() {
        return Err(AnalyzeError::unsupported_query_shape(
            "recursive CTE definitions do not support an immediate WITH, ORDER BY, OFFSET, or LIMIT",
            cte.query.span,
        ));
    }
    // Validate the anchor's declared profile before catalog lookup, including
    // the existing no-explicit-list requirement for SELECT anchors.
    if cte.columns.is_none() && root_select(anchor).is_none() {
        return Err(AnalyzeError::invalid_query_shape(
            "recursive CTE anchor must be a SELECT statement",
            anchor.span(),
        ));
    }
    Ok(Some(RecursiveCteDefinition {
        anchor,
        steps: operands,
        references: visitor.references.expect("recursive sites were requested"),
        distinct,
    }))
}

fn root_select(mut body: &SetExpr) -> Option<&Select> {
    loop {
        match body {
            SetExpr::Select(select) => return Some(select),
            SetExpr::Query(query) => body = query.query.body.as_ref(),
            SetExpr::Values(_) | SetExpr::Table(_) | SetExpr::SetOperation(_) => return None,
        }
    }
}

struct UnionChain<'a> {
    distinct: bool,
    operands: Vec<&'a SetExpr>,
    mixed_quantifiers: bool,
}

fn extract_union_chain(expr: &SetExpr) -> Result<Option<UnionChain<'_>>, AnalyzeError> {
    let SetExpr::SetOperation(root) = expr else {
        return Ok(None);
    };
    if root.operator != SetOperator::Union || root.corresponding.is_some() {
        return Ok(None);
    }
    let exhausted =
        |_| AnalyzeError::control(novarocks_type_contract::CompileControlError::ResourceExhausted);
    let distinct = root.distinct;
    let mut operands = Vec::new();
    let mut mixed_quantifiers = false;
    let mut pending = Vec::new();
    pending.try_reserve(1).map_err(exhausted)?;
    pending.push(expr);
    while let Some(expr) = pending.pop() {
        if let SetExpr::SetOperation(operation) = expr
            && operation.operator == SetOperator::Union
            && operation.corresponding.is_none()
        {
            mixed_quantifiers |= distinct != operation.distinct;
            pending
                .try_reserve(operation.inputs.len())
                .map_err(exhausted)?;
            pending.extend(operation.inputs.iter().rev());
        } else {
            operands.try_reserve(1).map_err(exhausted)?;
            operands.push(expr);
        }
    }
    Ok((operands.len() >= 2).then_some(UnionChain {
        distinct,
        operands,
        mixed_quantifiers,
    }))
}

pub(super) fn derive_column_aliases(
    cte: &novarocks_sql_parser::ast::Cte,
    anchor: &SetExpr,
) -> Result<Vec<Ident>, AnalyzeError> {
    if let Some(columns) = &cte.columns {
        if columns.is_empty() {
            return Err(AnalyzeError::unsupported_query_shape(
                "empty CTE column aliases are not supported",
                cte.span,
            ));
        }
        return Ok(columns.clone());
    }
    let Some(select) = root_select(anchor) else {
        return Err(AnalyzeError::invalid_query_shape(
            "recursive CTE anchor must be a SELECT statement",
            anchor.span(),
        ));
    };
    Ok(select
        .projection
        .iter()
        .enumerate()
        .map(|(index, item)| {
            projection_alias(item)
                .unwrap_or_else(|| synthetic_ident(format!("__nr_rec_col_{index}"), cte.span))
        })
        .collect())
}

fn projection_alias(item: &SelectItem) -> Option<Ident> {
    let SelectItem::SingleColumn(column) = item else {
        return None;
    };
    column.alias.clone().or_else(|| {
        ast::identifier_chain_observed(&column.expression, |_| {
            Ok::<(), std::convert::Infallible>(())
        })
        .unwrap_or_else(|never| match never {})
        .map(|chain| chain.last().clone())
    })
}

fn synthetic_ident(value: String, span: Span) -> Ident {
    Ident {
        value,
        quoted: false,
        span,
    }
}

struct TableReferenceVisitor<'a> {
    target: &'a str,
    found: bool,
    references: Option<Vec<RecursiveReferenceSite>>,
}

impl Visit for TableReferenceVisitor<'_> {
    fn visit_query(&mut self, query: &Query) {
        scan_query_for_table_reference(self, query);
    }

    fn visit_table(&mut self, table: &ast::Table) {
        let name = &table.name;
        if name.parts.len() == 1 && name.parts[0].value.eq_ignore_ascii_case(self.target) {
            self.found = true;
            if let Some(references) = &mut self.references {
                references.push(RecursiveReferenceSite::new(table));
            }
        }
        novarocks_sql_parser::ast::walk_table(self, table);
    }
}

fn set_expr_references_table(expr: &SetExpr, target: &str) -> bool {
    let mut visitor = TableReferenceVisitor {
        target,
        found: false,
        references: None,
    };
    scan_set_expr_for_table_reference(&mut visitor, expr);
    visitor.found
}

pub(super) fn cte_is_used(name: &str, following_ctes: &[ast::Cte], owner: &Query) -> bool {
    let mut visitor = TableReferenceVisitor {
        target: name,
        found: false,
        references: None,
    };
    for cte in following_ctes {
        if cte.name.value.eq_ignore_ascii_case(name) {
            return visitor.found;
        }
        scan_query_for_table_reference(&mut visitor, &cte.query);
    }
    scan_set_expr_for_table_reference(&mut visitor, &owner.body);
    novarocks_sql_parser::ast::walk_query_modifiers(&mut visitor, &owner.modifiers);
    visitor.found
}

fn scan_query_for_table_reference(visitor: &mut TableReferenceVisitor<'_>, query: &Query) {
    for property in &query.session_properties {
        visitor.visit_expr(&property.value);
    }
    let mut outer_target_visible = true;
    if let Some(with) = &query.with {
        for cte in &with.ctes {
            if outer_target_visible {
                if cte.name.value.eq_ignore_ascii_case(visitor.target) {
                    // A same-name nested CTE owns its definition and every
                    // following reference in this WITH scope. It must not be
                    // attributed to the enclosing recursive CTE anchor.
                    outer_target_visible = false;
                } else {
                    scan_query_for_table_reference(visitor, cte.query.as_ref());
                }
            }
        }
    }
    if !outer_target_visible {
        return;
    }
    scan_set_expr_for_table_reference(visitor, query.body.as_ref());
    novarocks_sql_parser::ast::walk_query_modifiers(visitor, &query.modifiers);
}

fn scan_set_expr_for_table_reference(visitor: &mut TableReferenceVisitor<'_>, expr: &SetExpr) {
    match expr {
        SetExpr::Select(select) => {
            for item in &select.projection {
                match item {
                    SelectItem::SingleColumn(column) => visitor.visit_expr(&column.expression),
                    SelectItem::AllColumns(columns) => {
                        if let Some(target) = &columns.target {
                            visitor.visit_expr(target);
                        }
                    }
                }
            }
            if let Some(relation) = &select.from {
                visitor.visit_relation(relation);
            }
            if let Some(selection) = &select.selection {
                visitor.visit_expr(selection);
            }
            if let Some(group_by) = &select.group_by {
                visitor.visit_group_by(group_by);
            }
            if let Some(having) = &select.having {
                visitor.visit_expr(having);
            }
            for window in &select.windows {
                for expression in &window.specification.partition_by {
                    visitor.visit_expr(expression);
                }
                for order in window
                    .specification
                    .order_by
                    .iter()
                    .flat_map(|order| &order.items)
                {
                    visitor.visit_expr(&order.sort_key);
                }
                if let Some(frame) = &window.specification.window_frame {
                    scan_window_frame_bound_for_table_reference(visitor, &frame.start_bound);
                    if let Some(end_bound) = &frame.end_bound {
                        scan_window_frame_bound_for_table_reference(visitor, end_bound);
                    }
                }
            }
            novarocks_sql_parser::ast::walk_query_modifiers(visitor, &select.modifiers);
        }
        SetExpr::Values(values) => {
            for row in &values.rows {
                visitor.visit_expr(row);
            }
        }
        SetExpr::Query(query) => scan_query_for_table_reference(visitor, &query.query),
        SetExpr::Table(table) => visitor.visit_table(table),
        SetExpr::SetOperation(operation) => {
            for input in &operation.inputs {
                scan_set_expr_for_table_reference(visitor, input);
            }
        }
    }
}

fn scan_window_frame_bound_for_table_reference(
    visitor: &mut TableReferenceVisitor<'_>,
    bound: &novarocks_sql_parser::ast::WindowFrameBound,
) {
    match bound {
        novarocks_sql_parser::ast::WindowFrameBound::Preceding(Some(expression), _)
        | novarocks_sql_parser::ast::WindowFrameBound::Following(Some(expression), _) => {
            visitor.visit_expr(expression)
        }
        _ => {}
    }
}

fn remove_bare_top_level_dual(query: &mut Query) {
    let SetExpr::Select(select) = query.body.as_mut() else {
        return;
    };
    if select.selection.is_some()
        || select.group_by.is_some()
        || select.having.is_some()
        || !select.windows.is_empty()
        || !select.modifiers.is_empty()
        || query.modifiers.order_by.is_some()
        || query.modifiers.limit.is_some()
        || query.modifiers.offset.is_some()
    {
        return;
    }
    let Some(ast::Relation::Table(table)) = &select.from else {
        return;
    };
    let name = &table.name;
    if name.parts.len() == 1
        && name.parts[0].value.eq_ignore_ascii_case("dual")
        && !name.parts[0].quoted
        && table.query_period.is_none()
        && table.branch.is_none()
    {
        select.from = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_sql_parser::ast::SyntaxEq;

    fn parse_query(sql: &str) -> Query {
        novarocks_sql_parser::parser::parse_query(sql).expect("typed query should parse")
    }

    fn inline_function() -> novarocks_sql_parser::ast::FunctionSpecification {
        use novarocks_sql_parser::{SYNTHETIC, ast, build};
        ast::FunctionSpecification {
            name: build::object_name(vec![build::ident("f", false)]).unwrap(),
            parameters: vec![],
            returns: build::simple_type("bigint"),
            characteristics: vec![],
            body: ast::RoutineBody::Sql(ast::ControlStatement::Return(ast::ReturnStatement {
                value: build::integer(1),
                span: SYNTHETIC,
            })),
            span: Span::new(4, 18),
        }
    }

    #[test]
    fn inline_functions_are_rejected_in_every_query_scope_before_catalog_discovery() {
        struct AddFunction;
        impl ast::Fold for AddFunction {
            fn fold_query(&mut self, mut query: Query) -> Query {
                query.functions.push(inline_function());
                query
            }
        }

        // The outer Fold only enters child queries; the root is tested
        // separately. Unknown calls and relations must never win this error.
        for sql in [
            "WITH x AS (SELECT missing_function() FROM missing_table) SELECT * FROM x",
            "SELECT * FROM (SELECT missing_function() FROM missing_table) AS x",
            "SELECT (SELECT missing_function() FROM missing_table)",
            "(SELECT missing_function() FROM missing_table) UNION ALL SELECT 2",
        ] {
            let query = novarocks_sql_parser::ast::fold_query(&mut AddFunction, parse_query(sql));
            assert!(query.functions.is_empty());
            let error = preanalyze(query).unwrap_err();
            assert_eq!(
                error.kind(),
                crate::analyze_error::AnalyzeErrorKind::UnsupportedExpression
            );
            assert!(
                error.to_string().contains("Inline functions"),
                "{sql}: {error}"
            );
        }
        let mut query = parse_query("SELECT missing_function() FROM missing_table");
        query.functions.push(inline_function());
        let error = preanalyze(query).unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::UnsupportedExpression
        );
        assert!(error.to_string().contains("Inline functions"));
    }

    #[test]
    fn preserves_original_recursive_body_before_catalog_lookup() {
        let query = parse_query(
            "WITH RECURSIVE n AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM n) SELECT x FROM n",
        );
        let prepared = preanalyze(query.clone()).expect("recursive CTE shape should be admitted");
        assert!(query.syntax_eq(&prepared));
        let with = prepared.with.expect("WITH must remain");
        let definition = recursive_cte_definition(&with.ctes[0]).unwrap().unwrap();
        assert_eq!(definition.steps.len(), 1);
        assert!(set_expr_references_table(definition.steps[0], "n"));
    }

    #[test]
    fn recursive_anchor_self_reference_fails_before_catalog_lookup() {
        let query =
            parse_query("WITH RECURSIVE n AS (SELECT * FROM n UNION ALL SELECT 1) SELECT * FROM n");
        let error = preanalyze(query).expect_err("recursive anchor must be rejected");
        assert_eq!(error.message(), "unknown table: n");
    }

    #[test]
    fn recursive_anchor_nested_predicate_self_reference_fails_before_catalog_lookup() {
        let query = parse_query(
            "WITH RECURSIVE n AS (SELECT 1 WHERE 1 IN (SELECT 1 FROM n) UNION ALL SELECT 2) SELECT * FROM n",
        );
        let error = preanalyze(query).expect_err("recursive nested predicate must be rejected");
        assert_eq!(error.message(), "unknown table: n");
    }

    #[test]
    fn recursive_anchor_nested_with_cte_body_self_reference_fails_before_catalog_lookup() {
        let query = parse_query(
            "WITH RECURSIVE n AS (SELECT 1 WHERE EXISTS (WITH x AS (SELECT * FROM n) SELECT 1 FROM x) UNION ALL SELECT 2) SELECT * FROM n",
        );
        let error = preanalyze(query).expect_err("recursive nested CTE body must be rejected");
        assert_eq!(error.message(), "unknown table: n");
    }

    #[test]
    fn recursive_anchor_nested_same_name_with_shadows_outer_cte() {
        let query = parse_query(
            "WITH RECURSIVE n AS (SELECT 1 WHERE EXISTS (WITH n AS (SELECT 1) SELECT 1 FROM n) UNION ALL SELECT 2) SELECT * FROM n",
        );
        assert!(preanalyze(query).is_ok());
    }

    #[test]
    fn recognizes_outer_reference_before_nested_same_name_cte() {
        let query = parse_query(
            "WITH RECURSIVE n AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM n WHERE EXISTS (WITH x AS (SELECT * FROM n), n AS (SELECT 1) SELECT 1 FROM x)) SELECT x FROM n",
        );
        let query = preanalyze(query).expect("recursive CTE should be admitted");
        let with = query.with.expect("WITH must remain");
        assert!(set_expr_references_table(
            with.ctes[0].query.body.as_ref(),
            "n"
        ));
    }

    #[test]
    fn recognizes_recursive_reference_inside_predicate_subquery() {
        let query = parse_query(
            "WITH RECURSIVE n AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM n WHERE EXISTS (SELECT 1 FROM n)) SELECT x FROM n",
        );
        let query = preanalyze(query).expect("recursive CTE should be admitted");
        let with = query.with.expect("WITH must remain");
        assert!(set_expr_references_table(
            with.ctes[0].query.body.as_ref(),
            "n"
        ));
    }

    #[test]
    fn preserves_recursive_syntax_inside_expression_subquery() {
        let query = parse_query(
            "SELECT EXISTS (WITH RECURSIVE n AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM n) SELECT x FROM n)",
        );
        let query = preanalyze(query).expect("recursive expression subquery should be admitted");
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select");
        };
        let SelectItem::SingleColumn(projection_column) = &select.projection[0] else {
            panic!("expected EXISTS predicate");
        };
        assert!(projection_column.alias.is_none(), "anonymous projection");
        let Expr::Exists(exists) = &projection_column.expression else {
            panic!("expected EXISTS predicate");
        };
        let Expr::Subquery(subquery) = &exists.subquery else {
            panic!("EXISTS query wrapper")
        };
        let with = subquery
            .query
            .with
            .as_ref()
            .expect("nested WITH must remain");
        assert!(set_expr_references_table(
            with.ctes[0].query.body.as_ref(),
            "n"
        ));
    }

    #[test]
    fn removes_only_bare_top_level_dual() {
        let query = preanalyze(parse_query("SELECT 1 FROM dual")).expect("prepass");
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select");
        };
        assert!(select.from.is_none());

        let query = preanalyze(parse_query("SELECT 1 FROM dual WHERE 1 = 1")).expect("prepass");
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select");
        };
        assert!(select.from.is_some());
    }

    #[test]
    fn inner_join_keeps_constraint_during_prepass() {
        let query =
            novarocks_sql_parser::parser::parse_query("SELECT * FROM a JOIN b ON a.id = b.id")
                .expect("parse an inner join");
        let query = preanalyze(query).expect("prepass");
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select");
        };
        let Some(ast::Relation::Join(join)) = &select.from else {
            panic!("expected join");
        };
        assert_eq!(join.kind, ast::JoinType::Inner);
        assert!(matches!(join.criteria, Some(ast::JoinCriteria::On(_))));
    }
}
