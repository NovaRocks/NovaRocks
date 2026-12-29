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

//! SQL relation fields are separate from planner value labels.

use super::{ProjectItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use novarocks_scalar_types::FunctionValueType;

#[derive(Clone, Debug)]
pub(crate) struct AnalyzedOutputField {
    pub column_id: ColumnId,
    /// Internal value label; never grants SQL name visibility.
    pub name: String,
    pub field_name: Option<String>,
    /// Explicit alias on this output occurrence.
    pub aliased: bool,
    pub value_type: FunctionValueType,
    pub is_internal: bool,
}

impl AnalyzedOutputField {
    pub(crate) fn column_ref(&self) -> TypedExpr {
        TypedExpr {
            kind: super::ExprKind::ColumnRef {
                column_id: self.column_id,
                qualifier: None,
                column: self.name.clone(),
            },
            value_type: self.value_type.clone(),
        }
    }

    pub(crate) fn planner_column(&self) -> OutputColumn {
        OutputColumn {
            column_id: self.column_id,
            name: self.name.clone(),
            value_type: self.value_type.clone(),
            is_internal: self.is_internal,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AnalyzedProjectItem {
    pub expr: TypedExpr,
    pub output_name: String,
    pub output_column_id: ColumnId,
}

impl AnalyzedProjectItem {
    pub(crate) fn into_planner(self) -> ProjectItem {
        ProjectItem {
            expr: self.expr,
            output_name: self.output_name,
            output_column_id: self.output_column_id,
        }
    }
}

pub(crate) fn planner_columns(fields: &[AnalyzedOutputField]) -> Vec<OutputColumn> {
    fields
        .iter()
        .map(AnalyzedOutputField::planner_column)
        .collect()
}

/// Apply a visible relation column list without counting lineage fields.
pub(crate) fn apply_column_aliases(
    fields: &mut [AnalyzedOutputField],
    aliases: &[novarocks_sql_parser::ast::Ident],
    span: novarocks_sql_parser::Span,
) -> Result<(), crate::analyze_error::AnalyzeError> {
    if aliases.is_empty() {
        return Ok(());
    }
    let visible = fields.iter().filter(|field| !field.is_internal).count();
    if visible != aliases.len() {
        return Err(
            crate::analyze_error::AnalyzeError::mismatched_column_aliases(
                format!(
                    "Column alias list has {} entries but relation has {visible} columns available",
                    aliases.len()
                ),
                span,
            ),
        );
    }
    for (field, alias) in fields
        .iter_mut()
        .filter(|field| !field.is_internal)
        .zip(aliases)
    {
        field.field_name = Some(alias.value.clone());
        field.name = alias.value.clone();
    }
    Ok(())
}

/// Definitions require natural names in original visible occurrence order.
pub(crate) fn validate_definition_column_names(
    fields: &[AnalyzedOutputField],
    span: impl Into<Option<novarocks_sql_parser::Span>>,
) -> Result<Vec<String>, crate::analyze_error::AnalyzeError> {
    validate_definition_field_names(
        fields
            .iter()
            .filter(|field| !field.is_internal)
            .map(|field| field.field_name.as_deref()),
        span.into(),
    )
}

/// Explicit CTAS column names replace the entire visible output list. The
/// query still owns the order and value types of those occurrences.
pub(crate) fn ctas_names<'a>(
    fields: impl IntoIterator<Item = Option<&'a str>>,
    aliases: Option<&[String]>,
    span: Option<novarocks_sql_parser::Span>,
) -> Result<Vec<String>, crate::analyze_error::AnalyzeError> {
    let Some(aliases) = aliases else {
        return validate_definition_field_names(fields, span);
    };
    let width = fields.into_iter().count();
    if aliases.len() != width {
        return Err(
            crate::analyze_error::AnalyzeError::mismatched_column_aliases(
                format!(
                    "Column alias list has {} entries but query has {width} columns",
                    aliases.len()
                ),
                span,
            ),
        );
    }
    validate_definition_field_names(aliases.iter().map(|name| Some(name.as_str())), span)
}

/// A frozen root can use the same name check without rebuilding analysis fields.
pub(crate) fn validate_definition_field_names<'a>(
    fields: impl IntoIterator<Item = Option<&'a str>>,
    span: Option<novarocks_sql_parser::Span>,
) -> Result<Vec<String>, crate::analyze_error::AnalyzeError> {
    use crate::analyze_error::AnalyzeError;
    let fields = fields.into_iter().collect::<Vec<_>>();
    let mut seen = std::collections::HashSet::new();
    let mut names = Vec::with_capacity(fields.len());
    for (ordinal, field) in fields.into_iter().enumerate() {
        let name = field.ok_or_else(|| {
            AnalyzeError::missing_column_name(
                format!("Column name not specified at position {}", ordinal + 1),
                span,
            )
        })?;
        if !seen.insert(name.to_lowercase()) {
            return Err(AnalyzeError::duplicate_column_name(
                format!("Column name '{name}' specified more than once"),
                span,
            ));
        }
        names.push(name.to_owned());
    }
    Ok(names)
}

#[cfg(test)]
mod tests;
