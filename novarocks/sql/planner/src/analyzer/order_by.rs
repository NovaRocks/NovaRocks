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

//! Query-level ORDER BY. A name in a sort key reads an output column first,
//! then the input of the SELECT list.

use std::collections::HashMap;

use novarocks_sql_parser::{
    Span,
    ast::{self, SyntaxEq},
};

use super::scope::AnalyzerScope;
use super::subquery_rewrite::{expr_contains_placeholder, placeholder_is_aggregate_input};
use super::{AnalyzerContext, contains_subquery_placeholder, helpers};
use crate::analysis::expr_identity::typed_expr_semantically_eq;
use crate::analysis::scalar_effects::as_analyze_error;
use crate::analysis::walk::{
    Visit, rewrite_expression, try_for_each_query_expression, try_walk_expression,
};
use crate::analysis::{
    AggregateOccurrence, AnalyzedOutputField, ExprKind, LocalBindingId, QueryBody, QuerySortItem,
    QuerySortKey, ResolvedSelect, SubqueryInfo, SubqueryKind, TypedExpr, any_expression,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::column_id::ColumnId;

/// SELECT items before their subqueries become relations.
pub(super) struct SelectItems {
    items: Vec<TypedExpr>,
    subqueries: Vec<SubqueryInfo>,
}

/// Ids that stand for the output columns while a sort key is analyzed. An
/// output that passes a FROM column through keeps the id of that column, so
/// the ids of the query cannot tell which of the two a name read.
#[derive(Default)]
struct OutputBindings(HashMap<ColumnId, usize>);

impl OutputBindings {
    fn position(&self, expr: &TypedExpr) -> Option<usize> {
        match &expr.kind {
            ExprKind::ColumnRef { column_id, .. } => self.0.get(column_id).copied(),
            ExprKind::Nested(inner) => self.position(inner),
            _ => None,
        }
    }

    fn is_read_by(&self, expr: &TypedExpr) -> bool {
        any_expression(
            expr,
            &|expr| matches!(&expr.kind, ExprKind::ColumnRef { column_id, .. } if self.0.contains_key(column_id)),
        )
    }
}

/// What a subquery in a sort key does when its outer names resolve like the
/// other names of the key.
struct SortSubquery {
    info: SubqueryInfo,
    reads_output: bool,
    deterministic: bool,
}

struct SortKeyScope<'a> {
    names: AnalyzerScope,
    bindings: OutputBindings,
    /// The SELECT that this ORDER BY extends. The input of a set operation or
    /// of a parenthesized query is not visible to its ORDER BY.
    select: Option<&'a ResolvedSelect>,
    outputs: &'a [AnalyzedOutputField],
}

impl AnalyzerContext<'_> {
    /// Keep the SELECT items while a sort key can still be compared with them.
    pub(super) fn retain_select_items(&self, items: &[super::ProjectItem]) {
        let subqueries = self.collected_subqueries.borrow();
        if subqueries.is_empty() {
            return;
        }
        if let Some(state) = self.grouping_scope.borrow().as_ref()
            && state.sorted
        {
            *state.select_items.borrow_mut() = Some(SelectItems {
                items: items.iter().map(|item| item.expr.clone()).collect(),
                subqueries: subqueries.clone(),
            });
        }
    }

    pub(super) fn analyze_order_by(
        &self,
        order_by: Option<&ast::OrderBy>,
        syntax: &ast::SetExpr,
        outputs: &[AnalyzedOutputField],
        body: &QueryBody,
    ) -> Result<Vec<QuerySortItem>, AnalyzeError> {
        let Some(order_by) = order_by else {
            return Ok(Vec::new());
        };
        if order_by.items.is_empty() {
            return Err(AnalyzeError::invalid_argument(
                "ORDER BY requires a sort key",
                order_by.span,
            ));
        }
        let scope = self.sort_key_scope(syntax, body, outputs)?;
        let mut select_items = None;
        let mut sort_items = Vec::with_capacity(order_by.items.len());
        for item in &order_by.items {
            self.check_control()?;
            let key = match output_ordinal(&item.sort_key, outputs.len())? {
                Some(position) => {
                    check_orderable(self, &outputs[position].value_type, item.sort_key.span())?;
                    QuerySortKey::Output(position)
                }
                None => self.analyze_sort_key(item, &scope, &mut select_items)?,
            };
            let (asc, nulls_first) = helpers::sort_item_flags(item);
            sort_items.push(QuerySortItem {
                key,
                asc,
                nulls_first,
            });
        }
        // An ordinary aggregate in any sort key groups the entire input.
        // Check every window before replacing the temporary output bindings.
        if let (Some(select), ast::SetExpr::Select(input)) = (scope.select, syntax) {
            let grouped = select.has_aggregation || sort_items.iter().any(|item| {
                matches!(&item.key, QuerySortKey::Computed(key)
                    if any_expression(key, &|expr| matches!(expr.kind, ExprKind::AggregateCall { .. })))
            });
            if grouped && !select.has_aggregation {
                self.check_grouped_window_definitions(&input.windows, &select.group_by)?;
                for item in &select.projection {
                    self.check_grouped_window_inputs(
                        &item.expr,
                        &select.group_by,
                        input.span,
                        false,
                    )?;
                }
            }
            for (item, original) in sort_items.iter_mut().zip(&order_by.items) {
                let QuerySortKey::Computed(key) = &mut item.key else {
                    continue;
                };
                if grouped {
                    // SELECT outputs are available on every grouped row. Columns
                    // of an enclosing query hold one value for all rows.
                    let mut inputs = key.clone();
                    let mut keys = select.group_by.clone();
                    rewrite_expression(&mut inputs, &mut |expr| {
                        if scope.bindings.position(expr).is_some() {
                            expr.kind = ExprKind::StaticMark;
                        } else if let ExprKind::ColumnRef { column_id, .. } = &expr.kind
                            && (scope.names.level(*column_id) > 0
                                || self.is_enclosing_column(*column_id))
                        {
                            keys.push(expr.clone());
                        }
                        true
                    });
                    self.check_grouped_window_inputs(
                        &inputs,
                        &keys,
                        original.sort_key.span(),
                        true,
                    )?;
                    self.check_auto_grouped(&inputs, original.sort_key.span())?;
                }
                bind_outputs(key, &scope);
            }
        }
        Ok(sort_items)
    }

    fn sort_key_scope<'a>(
        &self,
        syntax: &ast::SetExpr,
        body: &'a QueryBody,
        outputs: &'a [AnalyzedOutputField],
    ) -> Result<SortKeyScope<'a>, AnalyzeError> {
        let mut names = self.new_scope();
        let mut owner = None;
        if let QueryBody::Select(select) = body {
            match syntax {
                ast::SetExpr::Select(_) => {
                    names = self.select_input_scope()?;
                    owner = Some(select);
                }
                // TABLE t outputs the columns of t under their qualified names.
                ast::SetExpr::Table(_) => {
                    if let Some(relation) = &select.from {
                        self.collect_relation_scope(relation, &mut names)?;
                    }
                }
                _ => {}
            }
        }
        let mut bindings = OutputBindings::default();
        let mut named = std::collections::HashSet::new();
        for (position, output) in outputs.iter().enumerate() {
            let Some(name) = &output.field_name else {
                continue;
            };
            // The first of several outputs with one name answers it.
            if !named.insert(name.to_lowercase()) {
                continue;
            }
            let id = self.alloc_column_id(None, name.clone(), output.value_type.clone());
            self.factory
                .borrow_mut()
                .transfer_value_provenance(output.column_id, id)
                .map_err(AnalyzeError::internal)?;
            names.add_output_name(name, id, output.value_type.clone());
            bindings.0.insert(id, position);
        }
        Ok(SortKeyScope {
            names,
            bindings,
            select: owner,
            outputs,
        })
    }

    fn select_input_scope(&self) -> Result<AnalyzerScope, AnalyzeError> {
        self.grouping_scope
            .borrow()
            .as_ref()
            .and_then(|state| state.from_scope.borrow().clone())
            .ok_or_else(|| AnalyzeError::internal("a SELECT has no analyzed input scope"))
    }

    fn analyze_sort_key(
        &self,
        item: &ast::SortItem,
        scope: &SortKeyScope<'_>,
        select_items: &mut Option<SelectItemKeys>,
    ) -> Result<QuerySortKey, AnalyzeError> {
        let span = item.sort_key.span();
        let bindings = &scope.bindings;
        let first_grouping_call = self.grouping_call_count();
        let mut key = self.analyze_expr(&item.sort_key, &scope.names)?;
        check_orderable(self, &key.value_type, span)?;
        if let Some(position) = bindings.position(&key) {
            return Ok(QuerySortKey::Output(position));
        }
        let subqueries = self.sort_key_subqueries(&key, scope)?;
        self.check_output_references(&key, &subqueries, bindings, first_grouping_call, span)?;

        let has_aggregate = any_expression(&key, &|expr| {
            matches!(expr.kind, ExprKind::AggregateCall { .. })
        });
        let Some(select) = scope.select else {
            if !subqueries.is_empty() {
                return Err(unsupported_subquery(item.span));
            }
            if has_aggregate {
                return Err(AnalyzeError::at(
                    AnalyzeErrorKind::ExpressionNotScalar,
                    "ORDER BY can aggregate only the input of its own SELECT",
                    span,
                ));
            }
            bind_outputs(&mut key, scope);
            return Ok(QuerySortKey::Computed(key));
        };
        if self.sort_key_is_deterministic(&key, &subqueries)? {
            if select_items.is_none() {
                *select_items = Some(self.select_item_keys(select)?);
            }
            let items = select_items.as_mut().expect("just prepared");
            if let Some(position) = self.matching_select_item(&key, &subqueries, items)? {
                return Ok(QuerySortKey::Output(position));
            }
        }
        if select.distinct {
            return Err(AnalyzeError::expression_not_in_distinct(
                "For SELECT DISTINCT, ORDER BY expressions must appear in select list",
                span,
            ));
        }
        if !subqueries.iter().all(|subquery| {
            matches!(subquery.info.kind, SubqueryKind::Scalar)
                && placeholder_is_aggregate_input(&key, subquery.info.id)
        }) {
            return Err(unsupported_subquery(item.span));
        }
        Ok(QuerySortKey::Computed(key))
    }

    /// Aggregates and GROUPING are done before the SELECT list is computed,
    /// so nothing they read can be an output column. Windows run after it.
    fn check_output_references(
        &self,
        key: &TypedExpr,
        subqueries: &[SortSubquery],
        bindings: &OutputBindings,
        first_grouping_call: usize,
        span: Span,
    ) -> Result<(), AnalyzeError> {
        let reads_output = |expr: &TypedExpr| {
            any_expression(expr, &|expr| match &expr.kind {
                ExprKind::ColumnRef { column_id, .. } => bindings.0.contains_key(column_id),
                ExprKind::SubqueryPlaceholder { id, .. } => subqueries
                    .iter()
                    .any(|subquery| subquery.info.id == *id && subquery.reads_output),
                _ => false,
            })
        };
        try_walk_expression(key, &mut |expr| {
            self.check_control()?;
            let ExprKind::AggregateCall {
                args,
                filter,
                order_by,
                ..
            } = &expr.kind
            else {
                return Ok(Visit::Continue);
            };
            if args.iter().chain(filter.as_deref()).any(reads_output) {
                return Err(AnalyzeError::unknown_column(
                    "Invalid reference to output projection attribute from ORDER BY aggregation",
                    span,
                ));
            }
            if order_by.iter().any(|item| reads_output(&item.expr)) {
                return Err(AnalyzeError::unknown_column(
                    "ORDER BY clause in aggregation function must not reference query output columns",
                    span,
                ));
            }
            Ok(Visit::SkipChildren)
        })?;
        if let Some(state) = self.grouping_scope.borrow().as_ref() {
            for call in &state.calls.borrow()[first_grouping_call..] {
                if call.typed_arguments.iter().any(reads_output) {
                    return Err(AnalyzeError::invalid_argument(
                        "Invalid reference to output of SELECT clause from grouping() expression in ORDER BY",
                        span,
                    ));
                }
            }
        }
        Ok(())
    }

    fn grouping_call_count(&self) -> usize {
        self.grouping_scope
            .borrow()
            .as_ref()
            .map_or(0, |state| state.calls.borrow().len())
    }

    /// Resolve the names inside each subquery of a key. The result only
    /// answers what they read. A subquery that the key keeps is analyzed again
    /// where it becomes a relation, and one that matches a SELECT item is not.
    fn sort_key_subqueries(
        &self,
        key: &TypedExpr,
        scope: &SortKeyScope<'_>,
    ) -> Result<Vec<SortSubquery>, AnalyzeError> {
        let mut found = Vec::new();
        if !contains_subquery_placeholder(key) {
            return Ok(found);
        }
        let infos: Vec<SubqueryInfo> = self
            .collected_subqueries
            .borrow()
            .iter()
            .filter(|info| {
                any_expression(key, &|expr| {
                    matches!(&expr.kind, ExprKind::SubqueryPlaceholder { id, .. } if *id == info.id)
                })
            })
            .cloned()
            .collect();
        // Only the occurrence that stays in the query reads its columns and
        // owns its nested subqueries and CTEs.
        let collected = self.collected_subqueries.take();
        let access = self.factory.borrow().access.clone();
        let ctes = self.cte_registry.borrow().clone();
        for info in infos {
            let mut reads_output = false;
            let mut deterministic = true;
            let effects = self.scalar_effects();
            let mut visit = |expr: &TypedExpr| {
                reads_output |= scope.bindings.is_read_by(expr);
                deterministic = deterministic
                    && !contains_subquery_placeholder(expr)
                    && effects
                        .typed(expr)
                        .map_err(as_analyze_error)?
                        .is_deterministic();
                Ok::<_, AnalyzeError>(true)
            };
            let (query, _) =
                self.analyze_query_in_scope_with_inner(&info.subquery, &scope.names)?;
            try_for_each_query_expression(&query, &mut visit)?;
            if let Some(probe) = &info.in_expr {
                match self.anonymous_row(probe)? {
                    Some(row) => {
                        for field in &row.fields {
                            visit(&self.analyze_expr(&field.expression, &scope.names)?)?;
                        }
                    }
                    None => {
                        visit(&self.analyze_expr(probe, &scope.names)?)?;
                    }
                }
            }
            found.push(SortSubquery {
                info,
                reads_output,
                deterministic,
            });
        }
        self.collected_subqueries.replace(collected);
        self.factory.borrow_mut().access = access;
        self.cte_registry.replace(ctes);
        Ok(found)
    }

    /// Compute the scalar subqueries that the aggregates of the sort keys read,
    /// below the same aggregation as those of SELECT and HAVING.
    pub(super) fn rewrite_order_aggregate_subqueries(
        &self,
        select: &mut ResolvedSelect,
        order_by: &mut [QuerySortItem],
    ) -> Result<(), AnalyzeError> {
        self.collected_subqueries.borrow_mut().retain(|subquery| {
            order_by.iter().any(|item| {
                matches!(&item.key, QuerySortKey::Computed(key)
                    if expr_contains_placeholder(key, subquery.id))
            })
        });
        if self.collected_subqueries.borrow().is_empty() {
            return Ok(());
        }
        let mut scope = self.select_input_scope()?;
        let visible = select.projection.len();
        let mut computed = Vec::new();
        for item in order_by {
            if let QuerySortKey::Computed(key) = &mut item.key {
                select.projection.push(super::ProjectItem {
                    expr: key.clone(),
                    output_name: String::new(),
                    output_column_id: ColumnId::UNSET,
                });
                computed.push(key);
            }
        }
        self.rewrite_subqueries(select, &mut scope)?;
        for (key, item) in computed.into_iter().zip(select.projection.drain(visible..)) {
            *key = item.expr;
        }
        Ok(())
    }

    fn sort_key_is_deterministic(
        &self,
        key: &TypedExpr,
        subqueries: &[SortSubquery],
    ) -> Result<bool, AnalyzeError> {
        if subqueries.iter().any(|subquery| !subquery.deterministic) {
            return Ok(false);
        }
        let mut scalar = std::borrow::Cow::Borrowed(key);
        if !subqueries.is_empty() {
            // Their own effects are settled above.
            rewrite_expression(scalar.to_mut(), &mut |expr| {
                if matches!(expr.kind, ExprKind::SubqueryPlaceholder { .. }) {
                    expr.kind = ExprKind::StaticMark;
                }
                true
            });
        }
        Ok(self
            .scalar_effects()
            .typed(&scalar)
            .map_err(as_analyze_error)?
            .is_deterministic())
    }

    fn select_item_keys(&self, select: &ResolvedSelect) -> Result<SelectItemKeys, AnalyzeError> {
        let retained = self
            .grouping_scope
            .borrow()
            .as_ref()
            .and_then(|state| state.select_items.borrow_mut().take());
        let (items, subqueries) = match retained {
            Some(retained) => (retained.items, retained.subqueries),
            None => (
                select
                    .projection
                    .iter()
                    .map(|item| item.expr.clone())
                    .collect(),
                Vec::new(),
            ),
        };
        let mut keys = SelectItemKeys {
            items,
            subqueries: SubqueryKeys::default(),
            occurrence: AggregateOccurrence::new(),
        };
        let mut items = std::mem::take(&mut keys.items);
        for item in &mut items {
            self.check_control()?;
            self.normalize_identity(item, &mut keys, |id| {
                subqueries.iter().find(|info| info.id == id)
            })?;
        }
        keys.items = items;
        Ok(keys)
    }

    /// The SELECT item that has the same syntax and the same bindings.
    fn matching_select_item(
        &self,
        key: &TypedExpr,
        subqueries: &[SortSubquery],
        items: &mut SelectItemKeys,
    ) -> Result<Option<usize>, AnalyzeError> {
        // No SELECT item can read an output column.
        if items.items.is_empty() || subqueries.iter().any(|subquery| subquery.reads_output) {
            return Ok(None);
        }
        let mut key = key.clone();
        self.normalize_identity(&mut key, items, |id| {
            subqueries
                .iter()
                .map(|subquery| &subquery.info)
                .find(|info| info.id == id)
        })?;
        for (position, item) in items.items.iter().enumerate() {
            let same = match (&key.kind, &item.kind) {
                // ROLLUP widens the declared type of a grouping column.
                (
                    ExprKind::ColumnRef {
                        column_id: left, ..
                    },
                    ExprKind::ColumnRef {
                        column_id: right, ..
                    },
                ) => left == right,
                _ => typed_expr_semantically_eq(&key, item, self.control)
                    .map_err(as_analyze_error)?,
            };
            if same {
                return Ok(Some(position));
            }
        }
        Ok(None)
    }

    /// Replace the identities that every written occurrence receives anew.
    /// Lambda parameters and names inside a subquery then compare by spelling,
    /// and column references still compare by binding.
    fn normalize_identity<'s>(
        &self,
        expr: &mut TypedExpr,
        keys: &mut SelectItemKeys,
        subquery: impl Fn(usize) -> Option<&'s SubqueryInfo>,
    ) -> Result<(), AnalyzeError> {
        let mut slots = HashMap::new();
        let mut locals = HashMap::new();
        let mut missing = false;
        let state = self.grouping_scope.borrow().clone();
        let calls = state.as_ref().map(|state| state.calls.borrow());
        let mut slot_of = |slot: i32| {
            let next = slots.len() as i32;
            *slots.entry(slot).or_insert(next)
        };
        let mut failure = None;
        rewrite_expression(expr, &mut |expr| {
            if failure.is_some() || missing {
                return false;
            }
            while matches!(expr.kind, ExprKind::Nested(_)) {
                let nested = std::mem::replace(&mut expr.kind, ExprKind::StaticMark);
                if let ExprKind::Nested(inner) = nested {
                    *expr = inner.into_inner();
                }
            }
            match &mut expr.kind {
                ExprKind::LambdaFunction { params, .. } => {
                    for param in params {
                        param.slot_id = slot_of(param.slot_id);
                    }
                }
                ExprKind::LambdaParamRef { slot_id, .. } => *slot_id = slot_of(*slot_id),
                ExprKind::Let { binding, .. } | ExprKind::LocalValue(binding) => {
                    let next = LocalBindingId(locals.len() as u32);
                    *binding = *locals.entry(*binding).or_insert(next);
                }
                ExprKind::AggregateCall { occurrence, .. } => {
                    *occurrence = keys.occurrence.clone();
                }
                // Each GROUPING call owns a mask column. Calls with the same
                // arguments hold the same value.
                ExprKind::ColumnRef { column_id, .. } => {
                    if let Some(calls) = &calls {
                        match first_equal_mask(calls, *column_id, self) {
                            Ok(Some(first)) => *column_id = first,
                            Ok(None) => {}
                            Err(error) => failure = Some(error),
                        }
                    }
                }
                ExprKind::SubqueryPlaceholder { id, .. } => match subquery(*id) {
                    Some(info) => *id = keys.subqueries.intern(info),
                    None => missing = true,
                },
                _ => {}
            }
            true
        });
        if let Some(error) = failure {
            return Err(error);
        }
        if missing {
            return Err(AnalyzeError::internal(
                "a subquery placeholder has no collected subquery",
            ));
        }
        Ok(())
    }
}

struct SelectItemKeys {
    items: Vec<TypedExpr>,
    subqueries: SubqueryKeys,
    occurrence: AggregateOccurrence,
}

/// Subqueries numbered by their spelling, without regard to identifier case.
#[derive(Default)]
struct SubqueryKeys(Vec<(ast::Query, Option<ast::Expr>)>);

impl SubqueryKeys {
    fn intern(&mut self, info: &SubqueryInfo) -> usize {
        let query = ast::Fold::fold_query(&mut IdentifierCase, (*info.subquery).clone());
        let probe = info
            .in_expr
            .as_deref()
            .map(|probe| ast::Fold::fold_expr(&mut IdentifierCase, probe.clone()));
        let found = self.0.iter().position(|(known, known_probe)| {
            known.syntax_eq(&query)
                && match (known_probe, &probe) {
                    (Some(left), Some(right)) => left.syntax_eq(right),
                    (None, None) => true,
                    _ => false,
                }
        });
        found.unwrap_or_else(|| {
            self.0.push((query, probe));
            self.0.len() - 1
        })
    }
}

struct IdentifierCase;

impl ast::Fold for IdentifierCase {
    fn fold_ident(&mut self, mut ident: ast::Ident) -> ast::Ident {
        ident.value = ident.value.to_lowercase();
        ident.quoted = false;
        ident
    }
}

fn first_equal_mask(
    calls: &[super::GroupingCall],
    mask: ColumnId,
    ctx: &AnalyzerContext<'_>,
) -> Result<Option<ColumnId>, AnalyzeError> {
    let Some(position) = calls.iter().position(|call| call.column_id == Some(mask)) else {
        return Ok(None);
    };
    'calls: for call in &calls[..position] {
        if call.typed_arguments.len() != calls[position].typed_arguments.len() {
            continue;
        }
        for (left, right) in call
            .typed_arguments
            .iter()
            .zip(&calls[position].typed_arguments)
        {
            if !typed_expr_semantically_eq(left, right, ctx.control).map_err(as_analyze_error)? {
                continue 'calls;
            }
        }
        return Ok(call.column_id);
    }
    Ok(None)
}

/// Point the key at the columns that the SELECT list really outputs.
fn bind_outputs(key: &mut TypedExpr, scope: &SortKeyScope<'_>) {
    rewrite_expression(key, &mut |expr| {
        if let Some(position) = scope.bindings.position(expr) {
            *expr = scope.outputs[position].column_ref();
        }
        true
    });
}

fn output_ordinal(key: &ast::Expr, outputs: usize) -> Result<Option<usize>, AnalyzeError> {
    let ast::Expr::Literal(ast::Literal {
        kind: ast::LiteralKind::Long { parsed_value, .. },
        ..
    }) = key
    else {
        return Ok(None);
    };
    let position = usize::try_from(*parsed_value).map_err(|error| {
        AnalyzeError::invalid_literal(format!("invalid ORDER BY position: {error}"), key.span())
    })?;
    if position == 0 || position > outputs {
        return Err(AnalyzeError::at(
            AnalyzeErrorKind::InvalidColumnReference,
            format!("ORDER BY position {position} is out of range (1..{outputs})"),
            key.span(),
        ));
    }
    Ok(Some(position - 1))
}

fn check_orderable(
    analyzer: &AnalyzerContext<'_>,
    value_type: &novarocks_scalar_types::FunctionValueType,
    span: Span,
) -> Result<(), AnalyzeError> {
    if let Some(leaf) = value_type.value_type().non_comparable_leaf() {
        return Err(AnalyzeError::type_mismatch(
            format!("ORDER BY cannot use a non-comparable {leaf} key"),
            span,
        ));
    }
    if value_type.value_type().contains_json_leaf() {
        return Err(AnalyzeError::type_mismatch(
            "ORDER BY requires an orderable type; the sort key contains JSON",
            span,
        ));
    }
    if !novarocks_functions::position_order::is_orderable_type(
        value_type.value_type(),
        &mut || analyzer.check_control(),
    )? {
        return Err(AnalyzeError::type_mismatch(
            "ORDER BY requires an orderable type",
            span,
        ));
    }
    Ok(())
}

fn unsupported_subquery(span: Span) -> AnalyzeError {
    AnalyzeError::unsupported_query_shape("subquery is not supported in ORDER BY", span)
}
