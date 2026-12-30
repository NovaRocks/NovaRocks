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

use novarocks_scalar_types::ValueKind;
use novarocks_sql_parser::{Span, ast};

use super::{
    AnalyzeError, AnalyzerContext, AnalyzerScope, ExprKind, OutputColumn, ProjectItem, TypedExpr,
};

type Projection = (Vec<ProjectItem>, Vec<OutputColumn>);

fn check_width(columns: &ast::AllColumns, width: usize) -> Result<(), AnalyzeError> {
    if !columns.aliases.is_empty() && columns.aliases.len() != width {
        return Err(AnalyzeError::mismatched_column_aliases(
            format!(
                "Column alias list has {} entries but relation has {width} columns",
                columns.aliases.len()
            ),
            columns.span,
        ));
    }
    Ok(())
}

fn alias(columns: &ast::AllColumns, index: usize) -> Option<String> {
    columns.aliases.get(index).map(|a| {
        if a.quoted {
            a.value.clone()
        } else {
            a.value.to_uppercase()
        }
    })
}

impl AnalyzerContext<'_> {
    pub(super) fn check_projection_grouping(
        &self,
        item: &ProjectItem,
        keys: &[TypedExpr],
        span: Span,
    ) -> Result<(), AnalyzeError> {
        if self
            .factory
            .borrow()
            .row_producers
            .contains_key(&item.output_column_id)
            && let ExprKind::FunctionCall { args, .. } = &item.expr.kind
        {
            // The original ROW must be grouped, even if all its fields are keys.
            return self.check_grouped_window_inputs(&args[0], keys, span, true);
        }
        self.check_grouped_window_inputs(&item.expr, keys, span, false)
    }

    pub(super) fn expand_columns(
        &self,
        columns: &ast::AllColumns,
        scope: &AnalyzerScope,
        local: &AnalyzerScope,
        grouped: bool,
    ) -> Result<Projection, AnalyzeError> {
        let Some(target) = &columns.target else {
            if !columns.aliases.is_empty() {
                return Err(AnalyzeError::unsupported_expression(
                    "SELECT * cannot have column aliases",
                    columns.span,
                ));
            }
            return self.expand_relation(columns, local.iter_columns().collect());
        };
        let Some(chain) = ast::identifier_chain_observed(target, |_| self.check_control())? else {
            return self.expand_row(columns, self.analyze_expr(target, scope)?, scope, grouped);
        };
        let mut parts = chain
            .iter_rev()
            .map(|id| id.value.to_lowercase())
            .collect::<Vec<_>>();
        parts.reverse();
        for layer in std::iter::once(scope).chain(self.enclosing.as_deref()) {
            let mut relation = Vec::new();
            let mut row = false;
            let mut level = usize::MAX;
            for field in layer.iter_columns() {
                self.check_control()?;
                let depth = layer.level(field.2);
                if depth > level {
                    continue;
                }
                let table = layer.matches_prefix(field, &parts);
                let qualified_row = parts.len() >= 2
                    && field.0.as_ref() == parts.first()
                    && field
                        .4
                        .as_deref()
                        .is_some_and(|name| name.to_lowercase() == parts[1])
                    && matches!(field.3.value_type().kind(), ValueKind::Struct(_));
                if !table && !qualified_row {
                    continue;
                }
                if depth < level {
                    level = depth;
                    row = false;
                    relation.clear();
                }
                if table {
                    relation.push(field);
                }
                row |= qualified_row;
            }
            if row {
                if !relation.is_empty() {
                    return Err(AnalyzeError::ambiguous_name(
                        format!("Reference '{}' is ambiguous", parts.join(".")),
                        columns.span,
                    ));
                }
                return self.expand_row(columns, self.analyze_expr(target, layer)?, scope, grouped);
            }
            if !relation.is_empty() {
                return self.expand_relation(columns, relation);
            }
        }
        Err(AnalyzeError::unknown_table(
            format!("Unable to resolve reference {}", parts.join(".")),
            columns.span,
        ))
    }

    fn expand_relation(
        &self,
        columns: &ast::AllColumns,
        mut fields: Vec<&super::scope::ScopedField>,
    ) -> Result<Projection, AnalyzeError> {
        let width = fields.len();
        fields.retain(|f| !self.factory.borrow().inaccessible_columns.contains(&f.2));
        if fields.is_empty() && width != 0 {
            return Err(AnalyzeError::unknown_table(
                "Relation has no accessible columns",
                columns.span,
            ));
        }
        check_width(columns, fields.len())?;
        let mut items = Vec::with_capacity(fields.len());
        let mut outputs = Vec::with_capacity(fields.len());
        for (i, (qualifier, column, id, ty, original)) in fields.into_iter().enumerate() {
            self.check_control()?;
            self.factory
                .borrow_mut()
                .access
                .reference(*id, columns.span);
            let renamed = alias(columns, i);
            let name = renamed.clone().unwrap_or_else(|| column.clone());
            let column_id = if renamed.is_some() {
                let new_id = self.alloc_column_id(None, name.clone(), ty.clone());
                self.factory
                    .borrow_mut()
                    .transfer_value_provenance(*id, new_id)
                    .map_err(AnalyzeError::internal)?;
                new_id
            } else {
                self.projected_column_id(*id, &name, ty)?
            };
            let expr = TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: *id,
                    qualifier: qualifier.clone(),
                    column: column.clone(),
                },
                value_type: ty.clone(),
            };
            items.push(ProjectItem {
                expr,
                output_name: name.clone(),
                output_column_id: column_id,
            });
            outputs.push(OutputColumn {
                aliased: false,
                field_name: renamed.or_else(|| original.clone()),
                name,
                column_id,
                value_type: ty.clone(),
                is_internal: false,
            });
        }
        Ok((items, outputs))
    }

    fn expand_row(
        &self,
        columns: &ast::AllColumns,
        base: TypedExpr,
        scope: &AnalyzerScope,
        grouped: bool,
    ) -> Result<Projection, AnalyzeError> {
        let ValueKind::Struct(fields) = base.value_type.value_type().kind() else {
            return Err(AnalyzeError::type_mismatch(
                "expected expression of type Row",
                columns.span,
            ));
        };
        check_width(columns, fields.len())?;
        let mut items = Vec::with_capacity(fields.len());
        let mut outputs = Vec::with_capacity(fields.len());
        // GROUP BY must see the original ROW, including for positional keys.
        // Outside grouping, a constructor exposes independent arguments. Keep unused expressions
        // eligible for projection pruning, including ones that can fail.
        let constructor = match &base.kind {
            ExprKind::FunctionCall { name, args, .. } if !grouped && name == "row" => Some(args),
            _ => None,
        };
        let producer = if constructor.is_none() {
            let id = self.alloc_column_id(None, "row".into(), base.value_type.clone());
            let logical = self.logical_output_type(None, &base, scope)?;
            self.factory.borrow_mut().set_logical_type(id, logical);
            Some(id)
        } else {
            None
        };
        for (i, field) in fields.iter().enumerate() {
            self.check_control()?;
            let field_name = alias(columns, i).or_else(|| field.row_name().map(str::to_owned));
            let name = field_name.clone().unwrap_or_else(|| format!("_col{i}"));
            let expr = match constructor {
                Some(args) => args[i].clone(),
                None => self.bind_row_field(base.clone(), i, columns.span)?,
            };
            let value_type = expr.value_type.clone();
            let column_id = self.alloc_column_id(None, name.clone(), value_type.clone());
            let logical = self.logical_output_type(None, &expr, scope)?;
            let mut factory = self.factory.borrow_mut();
            factory.set_logical_type(column_id, logical);
            if let Some(id) = producer {
                factory.row_producers.insert(column_id, id);
            }
            items.push(ProjectItem {
                expr,
                output_name: name.clone(),
                output_column_id: column_id,
            });
            outputs.push(OutputColumn {
                aliased: false,
                field_name,
                name,
                column_id,
                value_type,
                is_internal: false,
            });
        }
        Ok((items, outputs))
    }
}
