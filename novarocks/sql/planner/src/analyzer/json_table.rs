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

//! JSON_TABLE binds to one scalar root path, the UNNEST expansion of its
//! items, and one scalar path per column over the expanded item.
//!
//! Design: ADR-0432 (docs/adr/ADR-0432-expand-json-table-through-path-items.md)

use std::collections::HashSet;

use arrow::datatypes::DataType;
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql_parser::{Span, ast};

use crate::analysis::{
    AnalyzedOutputField, ComputedUnnest, ExprKind, ProjectItem, Relation, TypedExpr, UnnestRelation,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};

use super::AnalyzerContext;
use super::json_path::{ScalarPath, canonical_name};
use super::resolve_expr::ScalarSite;
use super::resolve_from::RelationAlias;
use super::scope::AnalyzerScope;

/// The first clause of `node` outside the supported single-level form.
pub(crate) fn unsupported_clause(node: &ast::JsonTable) -> Option<AnalyzeError> {
    if let Some(nested) = node.columns.iter().find_map(|column| match column {
        ast::JsonTableColumn::Nested(nested) => Some(nested),
        _ => None,
    }) {
        return Some(AnalyzeError::unsupported_expression(
            "NESTED PATH in JSON_TABLE is not supported",
            nested.span,
        ));
    }
    node.plan.as_ref().map(|plan| {
        let span = match plan {
            ast::JsonTablePlan::Default(plan) => plan.span,
            ast::JsonTablePlan::Specific(plan) => match plan {
                ast::JsonTableSpecificPlan::Leaf(plan) => plan.span,
                ast::JsonTableSpecificPlan::ParentChild(plan) => plan.span,
                ast::JsonTableSpecificPlan::Siblings(plan) => plan.span,
            },
        };
        AnalyzeError::unsupported_expression("PLAN in JSON_TABLE is not supported", span)
    })
}

/// The JSON_TABLE occurrence that `relation` names directly.
pub(super) fn occurrence(relation: &ast::Relation) -> Option<&ast::JsonTable> {
    match relation {
        ast::Relation::Aliased(node) => occurrence(&node.relation),
        ast::Relation::JsonTable(node) => Some(node),
        _ => None,
    }
}

impl AnalyzerContext<'_> {
    pub(super) fn analyze_json_table(
        &self,
        node: &ast::JsonTable,
        alias: Option<RelationAlias<'_>>,
        outer_scope: Option<&AnalyzerScope>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        if let Some(error) = unsupported_clause(node) {
            return Err(error);
        }
        let standalone;
        let input_scope = match outer_scope {
            Some(left) => left,
            None => {
                standalone = self.new_scope();
                &standalone
            }
        };

        let invocation = &node.path_invocation;
        self.validate_scalar(&invocation.input_expression, ScalarSite::JsonTableInput)?;
        for parameter in &invocation.path_parameters {
            self.validate_scalar(&parameter.parameter, ScalarSite::JsonTableParameter)?;
        }
        let mut input_applies = Vec::new();
        let inputs = std::iter::once(&invocation.input_expression)
            .chain(invocation.path_parameters.iter().map(|p| &p.parameter))
            .map(|input| {
                let input = self.single_row_expression(input).unwrap_or(input);
                self.bind_unnest_argument(input, input_scope, &mut input_applies)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let table_error = node
            .error_behavior
            .unwrap_or(ast::JsonTableErrorBehavior::Empty);
        let items = self.bind_json_path(
            invocation,
            ScalarPath::Items(table_error),
            inputs,
            [None, None],
            "JSON_TABLE",
            node.span,
            input_scope,
        )?;
        let args = vec![items];
        let (binding, item_types) = self.bind_unnest(&args, node.span)?;
        let [item_type] = item_types.as_slice() else {
            return Err(AnalyzeError::internal(
                "JSON_TABLE root path must expand to one item column",
            ));
        };
        let hidden = |name: &str, value_type: &FunctionValueType| AnalyzedOutputField {
            aliased: false,
            field_name: None,
            column_id: self.alloc_column_id(None, name.to_string(), value_type.clone()),
            name: name.to_string(),
            value_type: value_type.clone(),
            is_internal: true,
        };
        let mut expanded = vec![hidden("json_item", item_type)];
        let ordinality = node
            .columns
            .iter()
            .any(|column| matches!(column, ast::JsonTableColumn::Ordinality(_)))
            .then(|| {
                let field = hidden("ordinality", &FunctionValueType::new(DataType::Int64, true));
                let id = field.column_id;
                expanded.push(field);
                id
            });

        let mut names = HashSet::new();
        let mut declare = |name: &ast::Ident| {
            let canonical = canonical_name(name);
            if names.insert(canonical.clone()) {
                Ok(canonical)
            } else {
                Err(AnalyzeError::at(
                    AnalyzeErrorKind::DuplicateColumnOrPathName,
                    "All column and path names in JSON_TABLE invocation must be unique",
                    name.span,
                ))
            }
        };
        if let Some(name) = &invocation.path_name {
            declare(name)?;
        }
        let mut columns = Vec::with_capacity(node.columns.len());
        for column in &node.columns {
            self.check_control()?;
            let (name, value) = match column {
                ast::JsonTableColumn::Ordinality(column) => {
                    let position = expanded.last().expect("ordinality is expanded last");
                    (declare(&column.name)?, column_ref(position))
                }
                ast::JsonTableColumn::Value(column) => {
                    let name = declare(&column.name)?;
                    let value = self.analyze_value_column(
                        column,
                        &name,
                        table_error,
                        &expanded[0],
                        input_scope,
                    )?;
                    (name, value)
                }
                ast::JsonTableColumn::Query(column) => {
                    let name = declare(&column.name)?;
                    let value = self.analyze_query_column(
                        column,
                        &name,
                        table_error,
                        &expanded[0],
                        input_scope,
                    )?;
                    (name, value)
                }
                ast::JsonTableColumn::Nested(_) => {
                    return Err(AnalyzeError::internal(
                        "JSON_TABLE nested columns were not refused",
                    ));
                }
            };
            columns.push((name, value));
        }

        let aliases = alias.map(|alias| alias.columns).unwrap_or_default();
        if let Some(alias) = alias
            && !aliases.is_empty()
            && aliases.len() != columns.len()
        {
            return Err(AnalyzeError::mismatched_column_aliases(
                format!(
                    "Column alias list has {} entries but '{}' has {} columns available",
                    aliases.len(),
                    alias.name.value,
                    columns.len()
                ),
                alias.span,
            ));
        }
        let qualifier = alias.map(|alias| alias.name.value.clone());
        let mut scope = self.new_scope();
        let mut output_columns = Vec::with_capacity(columns.len());
        let mut items = Vec::with_capacity(columns.len());
        for (index, (name, expr)) in columns.into_iter().enumerate() {
            let name = aliases.get(index).map_or(name, |alias| alias.value.clone());
            let value_type = expr.value_type.clone();
            let logical = self.logical_output_type(None, &expr, input_scope)?;
            let column_id =
                self.alloc_column_id(qualifier.clone(), name.clone(), value_type.clone());
            self.factory
                .borrow_mut()
                .set_logical_type(column_id, logical);
            let field = AnalyzedOutputField {
                aliased: false,
                field_name: Some(name.clone()),
                column_id,
                name: name.clone(),
                value_type,
                is_internal: false,
            };
            scope.add_field(qualifier.as_deref(), &field);
            output_columns.push(field);
            items.push(ProjectItem {
                expr,
                output_name: name,
                output_column_id: column_id,
            });
        }
        Ok((
            Relation::Unnest(UnnestRelation {
                input_applies: input_applies.into(),
                ordinality,
                args,
                binding,
                output_columns,
                alias: qualifier,
                computed: Some(ComputedUnnest { expanded, items }),
            }),
            scope,
        ))
    }

    /// The expression of `(SELECT expression)`. Such a query returns exactly
    /// one row, so its value is the expression over the enclosing row.
    fn single_row_expression<'e>(&self, argument: &'e ast::Expr) -> Option<&'e ast::Expr> {
        let ast::Expr::Subquery(subquery) = argument else {
            return None;
        };
        let query = subquery.query.as_ref();
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        let plain = query.with.is_none()
            && query.functions.is_empty()
            && query.session_properties.is_empty()
            && query.modifiers.is_empty()
            && select.modifiers.is_empty()
            && select.from.is_none()
            && select.selection.is_none()
            && select.group_by.is_none()
            && select.having.is_none()
            && select.windows.is_empty();
        let [ast::SelectItem::SingleColumn(item)] = select.projection.as_slice() else {
            return None;
        };
        (plain
            && self
                .validate_scalar(&item.expression, ScalarSite::JsonTableInput)
                .is_ok())
        .then_some(&item.expression)
    }

    fn analyze_value_column(
        &self,
        column: &ast::JsonTableValueColumn,
        name: &str,
        table_error: ast::JsonTableErrorBehavior,
        item: &AnalyzedOutputField,
        input_scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let defaults = [column.empty_default.as_ref(), column.error_default.as_ref()];
        for default in defaults.into_iter().flatten() {
            self.validate_scalar(default, ScalarSite::JsonTableDefault)?;
        }
        let returning = self.json_path_return_type(Some(&column.data_type))?;
        self.bind_json_path(
            &column_invocation(column.json_path.as_ref(), name, column.span),
            ScalarPath::Value {
                returning: returning.as_ref(),
                on_empty: column.empty_behavior,
                on_error: column.error_behavior.unwrap_or(match table_error {
                    ast::JsonTableErrorBehavior::Empty => ast::JsonValueBehavior::Null,
                    ast::JsonTableErrorBehavior::Error => ast::JsonValueBehavior::Error,
                }),
            },
            vec![column_ref(item)],
            defaults,
            "JSON_TABLE",
            column.span,
            input_scope,
        )
    }

    fn analyze_query_column(
        &self,
        column: &ast::JsonTableQueryColumn,
        name: &str,
        table_error: ast::JsonTableErrorBehavior,
        item: &AnalyzedOutputField,
        input_scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let returning = self.json_path_return_type(Some(&column.data_type))?;
        self.bind_json_path(
            &column_invocation(column.json_path.as_ref(), name, column.span),
            ScalarPath::Query {
                returning: returning.as_ref(),
                format: Some(column.format),
                wrapper: column.wrapper_behavior,
                quotes: column.quotes_behavior,
                on_empty: column.empty_behavior,
                on_error: column.error_behavior.unwrap_or(match table_error {
                    ast::JsonTableErrorBehavior::Empty => ast::JsonQueryBehavior::Null,
                    ast::JsonTableErrorBehavior::Error => ast::JsonQueryBehavior::Error,
                }),
            },
            vec![column_ref(item)],
            [None, None],
            "JSON_TABLE",
            column.span,
            input_scope,
        )
    }
}

fn column_ref(field: &AnalyzedOutputField) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: field.column_id,
            qualifier: None,
            column: field.name.clone(),
        },
        value_type: field.value_type.clone(),
    }
}

/// A column path reads the current item and sees no PASSING variables. An
/// absent path selects the member with the column's canonical name.
fn column_invocation(
    path: Option<&ast::JsonPathString>,
    name: &str,
    span: Span,
) -> ast::JsonPathInvocation {
    let path = path.cloned().unwrap_or_else(|| {
        let member = name.replace('"', "\"\"");
        ast::JsonPathString::new(format!("lax $.\"{member}\""), span)
    });
    let item = ast::Expr::Identifier(ast::Ident {
        value: "json_item".to_string(),
        quoted: false,
        span,
    });
    ast::JsonPathInvocation::plain(item, path, span)
}
