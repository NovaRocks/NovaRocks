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

//! JSON_TABLE binds to one scalar call over the tree of its row paths, one
//! UNNEST expansion per nesting level, and one scalar path per column over the
//! expanded item.
//!
//! Design: ADR-0432 (docs/adr/ADR-0432-expand-json-table-through-path-items.md),
//! ADR-0433 (docs/adr/ADR-0433-return-nested-json-table-rows-from-one-call.md),
//! ADR-0435 (docs/adr/ADR-0435-combine-json-table-paths-inside-the-call.md)

use std::collections::HashSet;

use arrow::datatypes::DataType;
use novarocks_function_types::json_path::JsonPathRows;
use novarocks_sql_parser::{Span, ast};

use crate::analysis::{
    AnalyzedOutputField, ComputedUnnest, ExprKind, NestedUnnest, ProjectItem, Relation, TypedExpr,
    UnnestLevel, UnnestRelation,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::binding::SqlFunctionBinding;

use super::AnalyzerContext;
use super::json_path::{NestedPath, NestedPaths, ScalarPath, canonical_name};
use super::resolve_expr::ScalarSite;
use super::resolve_from::RelationAlias;
use super::scope::AnalyzerScope;

mod plan;

/// The JSON_TABLE occurrence that `relation` names directly.
pub(super) fn occurrence(relation: &ast::Relation) -> Option<&ast::JsonTable> {
    match relation {
        ast::Relation::Aliased(node) => occurrence(&node.relation),
        ast::Relation::JsonTable(node) => Some(node),
        _ => None,
    }
}

/// One declared column and the expansion level that computes it.
struct TableColumn {
    name: String,
    expr: TypedExpr,
    level: usize,
}

struct TableColumns<'a> {
    table_error: ast::JsonTableErrorBehavior,
    input_scope: &'a AnalyzerScope,
    span: Span,
    /// Canonical names of all columns and paths of the invocation.
    names: HashSet<String>,
    /// The hidden columns of each expansion, the root's first.
    levels: Vec<Vec<AnalyzedOutputField>>,
    /// The array and binding of each level after the root.
    nested: Vec<(TypedExpr, SqlFunctionBinding)>,
    /// Where each path's rows appear, by declaration position.
    paths: Vec<Option<ExpandedPath>>,
    /// The declaration position of the path analyzed next.
    next_path: usize,
    /// Columns in declaration order.
    columns: Vec<TableColumn>,
}

/// The hidden columns of one path in the level that expands it.
#[derive(Clone)]
struct ExpandedPath {
    level: usize,
    item: AnalyzedOutputField,
    position: AnalyzedOutputField,
}

impl TableColumns<'_> {
    fn declare(&mut self, name: &ast::Ident) -> Result<String, AnalyzeError> {
        let canonical = canonical_name(name);
        if self.names.insert(canonical.clone()) {
            Ok(canonical)
        } else {
            Err(AnalyzeError::at(
                AnalyzeErrorKind::DuplicateColumnOrPathName,
                "All column and path names in JSON_TABLE invocation must be unique",
                name.span,
            ))
        }
    }
}

impl AnalyzerContext<'_> {
    pub(super) fn analyze_json_table(
        &self,
        node: &ast::JsonTable,
        alias: Option<RelationAlias<'_>>,
        outer_scope: Option<&AnalyzerScope>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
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
        let mut input_subqueries = Vec::new();
        let inputs = std::iter::once(&invocation.input_expression)
            .chain(invocation.path_parameters.iter().map(|p| &p.parameter))
            .map(|input| {
                let input = self.single_row_expression(input).unwrap_or(input);
                self.bind_unnest_argument(input, input_scope, &mut input_subqueries)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let table_error = node
            .error_behavior
            .unwrap_or(ast::JsonTableErrorBehavior::Empty);
        let declared = plan::DeclaredPaths::new(&node.columns);
        // Trino checks the plan after all columns. Analyze them under the
        // default combination when the plan is refused.
        let (nested, refused) = match declared.bind(node) {
            Ok(nested) => (nested, None),
            Err(error) => (declared.default_plan(), Some(error)),
        };
        let rows = self.bind_json_path(
            invocation,
            ScalarPath::Items {
                on_error: table_error,
                nested: nested.as_ref(),
            },
            inputs,
            [None, None],
            "JSON_TABLE",
            node.span,
            input_scope,
        )?;
        let args = vec![rows];
        let (binding, expanded) = self.expand_path_rows(&args, node.span)?;
        let mut table = TableColumns {
            table_error,
            input_scope,
            span: node.span,
            names: HashSet::new(),
            levels: vec![expanded.clone()],
            nested: Vec::new(),
            paths: vec![None; declared.count],
            next_path: plan::ROOT,
            columns: Vec::new(),
        };
        if let Some(name) = &invocation.path_name {
            table.declare(name)?;
        }
        self.expand_path(
            plan::ROOT,
            nested.as_ref(),
            0,
            &mut expanded.into_iter(),
            &mut table,
        )?;
        self.analyze_path_columns(&node.columns, &mut table)?;
        if let Some(error) = refused {
            return Err(error);
        }
        let TableColumns {
            levels,
            nested,
            columns,
            ..
        } = table;
        let mut levels: Vec<_> = levels
            .into_iter()
            .map(|expanded| UnnestLevel {
                expanded,
                items: Vec::new(),
            })
            .collect();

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
        for (index, TableColumn { name, expr, level }) in columns.into_iter().enumerate() {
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
            levels[level].items.push(ProjectItem {
                expr,
                output_name: name,
                output_column_id: column_id,
            });
        }
        let mut levels = levels.into_iter();
        let root = levels.next().expect("the root level is always expanded");
        let nested = nested
            .into_iter()
            .zip(levels)
            .map(|((array, binding), level)| NestedUnnest {
                array,
                binding,
                level,
            })
            .collect();
        Ok((
            Relation::Unnest(UnnestRelation {
                input_subqueries: input_subqueries.into(),
                ordinality: None,
                args,
                binding,
                output_columns,
                alias: qualifier,
                computed: Some(ComputedUnnest { root, nested }),
            }),
            scope,
        ))
    }

    /// Expand an array of path rows into hidden columns. Each path of the
    /// expanded level has an item, a position and the arrays nested in it.
    fn expand_path_rows(
        &self,
        args: &[TypedExpr],
        span: Span,
    ) -> Result<(SqlFunctionBinding, Vec<AnalyzedOutputField>), AnalyzeError> {
        let (binding, types) = self.bind_unnest(args, span)?;
        let columns = types
            .into_iter()
            .map(|value_type| {
                let name = match value_type.data_type() {
                    DataType::Int64 => "json_ordinality",
                    DataType::List(_) => "json_rows",
                    _ => "json_item",
                };
                AnalyzedOutputField {
                    aliased: false,
                    field_name: None,
                    column_id: self.alloc_column_id(None, name.to_string(), value_type.clone()),
                    name: name.to_string(),
                    value_type,
                    is_internal: true,
                }
            })
            .collect();
        Ok((binding, columns))
    }

    /// Take the hidden columns of one path from the row that holds them and
    /// expand the arrays nested in it.
    fn expand_path(
        &self,
        position: usize,
        nested: Option<&NestedPaths>,
        level: usize,
        fields: &mut std::vec::IntoIter<AnalyzedOutputField>,
        table: &mut TableColumns<'_>,
    ) -> Result<(), AnalyzeError> {
        let (Some(item), Some(ordinal)) = (fields.next(), fields.next()) else {
            return Err(missing_columns());
        };
        table.paths[position] = Some(ExpandedPath {
            level,
            item,
            position: ordinal,
        });
        match nested {
            Some(nested) => self.expand_rows(&nested.nesting.rows, &nested.paths, fields, table),
            None => Ok(()),
        }
    }

    /// Expand the arrays of a combination, each followed by the arrays nested
    /// in its rows. CROSS factors thus multiply with the first one outermost.
    #[recursive::recursive]
    fn expand_rows(
        &self,
        rows: &JsonPathRows,
        mut paths: &[NestedPath],
        arrays: &mut std::vec::IntoIter<AnalyzedOutputField>,
        table: &mut TableColumns<'_>,
    ) -> Result<(), AnalyzeError> {
        let mut take = |rows: &JsonPathRows| {
            let (own, rest) = paths.split_at(rows.paths());
            paths = rest;
            own
        };
        if let JsonPathRows::Cross(factors) = rows {
            return factors
                .iter()
                .try_for_each(|factor| self.expand_rows(factor, take(factor), arrays, table));
        }
        let array = column_ref(&arrays.next().ok_or_else(missing_columns)?);
        let (binding, expanded) =
            self.expand_path_rows(std::slice::from_ref(&array), table.span)?;
        let level = table.levels.len();
        table.levels.push(expanded.clone());
        table.nested.push((array, binding));
        let mut fields = expanded.into_iter();
        for branch in rows.branches() {
            match (branch, take(branch)) {
                (JsonPathRows::Path, [path]) => self.expand_path(
                    path.position,
                    path.nested.as_ref(),
                    level,
                    &mut fields,
                    table,
                )?,
                (_, own) => self.expand_rows(branch, own, &mut fields, table)?,
            }
        }
        Ok(())
    }

    /// Analyze the columns of the next declared path.
    #[recursive::recursive]
    fn analyze_path_columns(
        &self,
        columns: &[ast::JsonTableColumn],
        table: &mut TableColumns<'_>,
    ) -> Result<(), AnalyzeError> {
        let path = table.paths.get(table.next_path).cloned().flatten();
        let ExpandedPath {
            level,
            item,
            position,
        } = path.ok_or_else(missing_columns)?;
        table.next_path += 1;
        for column in columns {
            self.check_control()?;
            let (name, expr) = match column {
                ast::JsonTableColumn::Ordinality(column) => {
                    (table.declare(&column.name)?, column_ref(&position))
                }
                ast::JsonTableColumn::Value(column) => {
                    let name = table.declare(&column.name)?;
                    let expr = self.analyze_value_column(
                        column,
                        &name,
                        table.table_error,
                        &item,
                        table.input_scope,
                    )?;
                    (name, expr)
                }
                ast::JsonTableColumn::Query(column) => {
                    let name = table.declare(&column.name)?;
                    let expr = self.analyze_query_column(
                        column,
                        &name,
                        table.table_error,
                        &item,
                        table.input_scope,
                    )?;
                    (name, expr)
                }
                ast::JsonTableColumn::Nested(nested) => {
                    if let Some(name) = &nested.path_name {
                        table.declare(name)?;
                    }
                    self.analyze_path_columns(&nested.columns, table)?;
                    continue;
                }
            };
            table.columns.push(TableColumn { name, expr, level });
        }
        Ok(())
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

fn missing_columns() -> AnalyzeError {
    AnalyzeError::internal("JSON_TABLE path lacks its expanded columns")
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

/// An absent path selects the member with the column's canonical name.
fn column_invocation(
    path: Option<&ast::JsonPathString>,
    name: &str,
    span: Span,
) -> ast::JsonPathInvocation {
    let path = path.cloned().unwrap_or_else(|| {
        let member = name.replace('"', "\"\"");
        ast::JsonPathString::new(format!("lax $.\"{member}\""), span)
    });
    item_invocation(path, span)
}

/// A path that reads the current item and sees no PASSING variables.
fn item_invocation(path: ast::JsonPathString, span: Span) -> ast::JsonPathInvocation {
    let item = ast::Expr::Identifier(ast::Ident {
        value: "json_item".to_string(),
        quoted: false,
        span,
    });
    ast::JsonPathInvocation::plain(item, path, span)
}
