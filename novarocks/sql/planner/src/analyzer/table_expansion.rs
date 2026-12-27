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

//! Relation-valued functions expanded by the SQL analyzer. An entry is an
//! implementation, not a declaration that might require a worker installation.
mod discovery;
pub use discovery::{StatementFunction, StatementFunctions};

use super::{AnalyzerContext, resolve_from::RelationAlias, scope::AnalyzerScope};
use crate::analysis::{AnalyzedOutputField, Relation, ResolvedQuery};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use ast::TableFunctionArgumentValue as Value;
use novarocks_sql_parser::{Span, ast};
use std::collections::BTreeSet;

#[derive(Clone, Copy)]
pub(crate) enum Expansion {
    ExcludeColumns,
}

const EXPANSIONS: &[Expansion] = &[Expansion::ExcludeColumns];

impl Expansion {
    fn name(self) -> &'static str {
        match self {
            Self::ExcludeColumns => "exclude_columns",
        }
    }

    pub(crate) fn lookup(name: &ast::ObjectName) -> Result<Option<Self>, AnalyzeError> {
        let Some((function, prefix)) = name.parts.split_last() else {
            return Ok(None);
        };
        let Some(entry) = EXPANSIONS
            .iter()
            .find(|entry| function.value.eq_ignore_ascii_case(entry.name()))
        else {
            return Ok(None);
        };
        if prefix.is_empty()
            || matches!(prefix, [catalog, schema] if catalog.value.eq_ignore_ascii_case("system") && schema.value.eq_ignore_ascii_case("builtin"))
        {
            Ok(Some(*entry))
        } else {
            Err(crate::compiler::table_changes::function_not_found(name))
        }
    }

    fn parameters(self) -> [Parameter; 2] {
        match self {
            Self::ExcludeColumns => [Parameter::Input, Parameter::Columns],
        }
    }

    pub(crate) fn validate_header(
        self,
        call: &ast::TableFunctionInvocation,
    ) -> Result<(), AnalyzeError> {
        let parameters = self.parameters();
        let args = &call.arguments;
        let span = args.first().map_or(call.span, |arg| arg.span);
        if args.len() > parameters.len() {
            return Err(AnalyzeError::invalid_argument(
                format!(
                    "Too many arguments. Expected at most {} arguments, got {} arguments",
                    parameters.len(),
                    args.len()
                ),
                span,
            ));
        }
        if args.iter().any(|arg| arg.name.is_some()) && args.iter().any(|arg| arg.name.is_none()) {
            return Err(AnalyzeError::invalid_argument(
                "All arguments must be passed by name or all must be passed positionally",
                span,
            ));
        }
        Ok(())
    }

    /// Catalog discovery needs only the original TABLE node. Defer diagnostics
    /// to ordered binding so an earlier semantic error cannot be masked.
    pub(crate) fn input_relation(
        self,
        call: &ast::TableFunctionInvocation,
    ) -> Option<&ast::Relation> {
        self.arguments(call)
            .map_while(Result::ok)
            .find_map(|arg| match arg {
                Argument::Input(table, _) => Some(table.table.as_ref()),
                Argument::Columns(_) => None,
            })
    }

    fn arguments(
        self,
        call: &ast::TableFunctionInvocation,
    ) -> impl Iterator<Item = Result<Argument<'_>, AnalyzeError>> {
        let parameters = self.parameters();
        let mut seen = [false; 2];
        call.arguments.iter().enumerate().map(move |(index, arg)| {
            let slot = if let Some(ident) = &arg.name {
                let name = canonical(ident);
                parameters
                    .iter()
                    .position(|param| param.name() == name)
                    .ok_or_else(|| invalid(format!("Unexpected argument name: {name}"), arg.span))?
            } else {
                index
            };
            let parameter = *parameters
                .get(slot)
                .ok_or_else(|| AnalyzeError::invalid_argument("Too many arguments", arg.span))?;
            if std::mem::replace(&mut seen[slot], true) {
                return Err(invalid(
                    format!("Duplicate argument name: {}", parameter.name()),
                    arg.span,
                ));
            }
            parameter.bind(arg)
        })
    }
}

#[derive(Clone, Copy)]
enum Parameter {
    Input,
    Columns,
}
impl Parameter {
    fn bind(self, arg: &ast::TableFunctionArgument) -> Result<Argument<'_>, AnalyzeError> {
        match (self, &arg.value) {
            (Parameter::Input, Value::Table(table)) => Ok(Argument::Input(table, arg.span)),
            (Parameter::Columns, Value::Descriptor(descriptor)) => {
                Ok(Argument::Columns(descriptor))
            }
            (Parameter::Input, Value::Expression(ast::Expr::FunctionCall(_))) => {
                Err(AnalyzeError::unsupported_expression(
                    "Invalid table argument INPUT. Table functions are not allowed as table function arguments",
                    arg.span,
                ))
            }
            (Parameter::Columns, Value::Expression(ast::Expr::FunctionCall(call)))
                if call
                    .name
                    .parts
                    .last()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("descriptor")) =>
            {
                Err(invalid(
                    "Invalid descriptor argument COLUMNS. Descriptors should be formatted as 'DESCRIPTOR(name [type], ...)'",
                    arg.span,
                ))
            }
            (_, value) => {
                let actual = match value {
                    Value::Table(_) => "table",
                    Value::Descriptor(_) => "descriptor",
                    Value::Expression(_) => "expression",
                };
                let expected = match self {
                    Parameter::Input => "table",
                    Parameter::Columns => "descriptor",
                };
                Err(invalid(
                    format!(
                        "Invalid argument {}. Expected {expected}, got {actual}",
                        self.name()
                    ),
                    arg.span,
                ))
            }
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Input => "INPUT",
            Self::Columns => "COLUMNS",
        }
    }
}

enum Argument<'a> {
    Input(&'a ast::TableFunctionTableArgument, Span),
    Columns(&'a ast::TableFunctionDescriptorArgument),
}

fn canonical(ident: &ast::Ident) -> String {
    if ident.quoted {
        ident.value.clone()
    } else {
        ident.value.to_uppercase()
    }
}

fn invalid(message: impl Into<String>, span: Span) -> AnalyzeError {
    AnalyzeError::invalid_function_argument(message, span)
}

impl AnalyzerContext<'_> {
    pub(super) fn expand_table_function(
        &self,
        entry: Expansion,
        call: &ast::TableFunctionInvocation,
        alias: Option<RelationAlias<'_>>,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        entry.validate_header(call)?;
        let mut input = None;
        let mut columns = None;
        for arg in entry.arguments(call) {
            match arg? {
                Argument::Input(table, span) => {
                    let (relation, scope) = self.row_input(table, span)?;
                    input = Some((table.table.as_ref(), span, relation, scope));
                }
                Argument::Columns(value) => {
                    if let Some(descriptor) = &value.descriptor {
                        for field in &descriptor.fields {
                            self.check_control()?;
                            if let Some(data_type) = &field.data_type {
                                super::helpers::sql_type_to_value_type(
                                    data_type,
                                    true,
                                    self.control,
                                )?;
                            }
                        }
                    }
                    columns = Some(value);
                }
            }
        }
        let span = call.arguments.first().map_or(call.span, |arg| arg.span);
        let (input, span_input, relation, input_scope) =
            input.ok_or_else(|| AnalyzeError::missing_argument("Missing argument: INPUT", span))?;
        let columns = columns
            .ok_or_else(|| AnalyzeError::missing_argument("Missing argument: COLUMNS", span))?;
        let retained = match entry {
            Expansion::ExcludeColumns => self.exclude_columns(&input_scope, columns)?,
        };
        let input_name = match input {
            ast::Relation::Aliased(a) => std::slice::from_ref(&a.alias),
            ast::Relation::Table(table) => table.name.parts.as_slice(),
            _ => &[],
        };
        if let Some(group) = call.copartitioning.first() {
            return Err(self.invalid_copartition(input_name, group, call.span));
        }
        if let Some(alias) = alias
            && let Some(last) = input_name.last()
            && alias.name.value.to_lowercase() == last.value.to_lowercase()
        {
            let name = input_name
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            return Err(AnalyzeError::at(
                AnalyzeErrorKind::DuplicateRangeVariable,
                format!(
                    "Relation alias: {} is a duplicate of input table name: {name}",
                    alias.name.value
                ),
                alias.name.span,
            ));
        }
        // Record required input columns before any outer pruning (including COUNT(*)).
        for field in &retained {
            self.check_control()?;
            self.factory
                .borrow_mut()
                .access
                .reference(field.column_id, span_input);
        }
        self.expansion_projection(super::project_query(relation, retained), alias, call.span)
    }

    fn row_input(
        &self,
        table: &ast::TableFunctionTableArgument,
        span: Span,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let input = table.table.as_ref();
        // An unaliased subquery is valid specifically in a TABLE argument.
        let (relation, input_scope) = if let ast::Relation::TableSubquery(node) = input {
            self.expansion_projection(self.analyze_query(&node.query)?, None, node.span)?
        } else {
            self.analyze_from_with_outer(input, None)?
        };
        if table.partition_by.is_some() {
            return Err(invalid(
                "Invalid argument INPUT. Partitioning specified for table argument with row semantics",
                span,
            ));
        }
        if table.order_by.is_some() {
            return Err(invalid(
                "Invalid argument INPUT. Ordering specified for table argument with row semantics",
                span,
            ));
        }
        if let Some(treatment) = &table.empty_table_treatment {
            return Err(invalid(
                "Invalid argument INPUT. Empty behavior specified for table argument with row semantics",
                treatment.span,
            ));
        }

        Ok((relation, input_scope))
    }

    fn exclude_columns(
        &self,
        scope: &AnalyzerScope,
        columns: &ast::TableFunctionDescriptorArgument,
    ) -> Result<Vec<AnalyzedOutputField>, AnalyzeError> {
        let descriptor = columns
            .descriptor
            .as_ref()
            .ok_or_else(|| invalid("COLUMNS descriptor is null", columns.span))?;
        let mut excluded = BTreeSet::new();
        for field in &descriptor.fields {
            self.check_control()?;
            if field.data_type.is_some() {
                return Err(invalid("COLUMNS descriptor contains types", columns.span));
            }
            excluded.insert(canonical(&field.name).to_lowercase());
        }
        let mut missing = excluded.clone();
        let mut retained = Vec::new();
        for (_, label, id, value_type, field_name) in scope.iter_columns() {
            self.check_control()?;
            if let Some(name) = field_name {
                let key = name.to_lowercase();
                if excluded.contains(&key) {
                    missing.remove(&key);
                    continue;
                }
            }
            retained.push(AnalyzedOutputField {
                column_id: *id,
                name: label.clone(),
                field_name: field_name.clone(),
                aliased: false,
                value_type: value_type.clone(),
                is_internal: false,
            });
        }
        if !missing.is_empty() {
            return Err(invalid(
                format!(
                    "Excluded columns: [{}] not present in the table",
                    missing.into_iter().collect::<Vec<_>>().join(", ")
                ),
                columns.span,
            ));
        }
        if retained.is_empty() {
            return Err(invalid("All columns are excluded", columns.span));
        }
        Ok(retained)
    }

    fn expansion_projection(
        &self,
        query: ResolvedQuery,
        alias: Option<RelationAlias<'_>>,
        span: Span,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let mut output_columns = query.output_columns.clone();
        let qualifier = alias.map(|a| a.name.value.as_str());
        let mut scope = self.new_scope();
        if let Some(alias) = alias {
            // Trino records canonical names only for table-function output
            // aliases. Input aliases and explicit SELECT items keep their spelling.
            if !alias.columns.is_empty() {
                let count = output_columns.len();
                if count != alias.columns.len() {
                    return Err(AnalyzeError::mismatched_column_aliases(
                        format!(
                            "Column alias list has {} entries but table function has {count} proper columns",
                            alias.columns.len()
                        ),
                        alias.span,
                    ));
                }
                for (field, name) in output_columns.iter_mut().zip(alias.columns) {
                    self.check_control()?;
                    field.name = canonical(name);
                    field.field_name = Some(field.name.clone());
                }
            }
            let mut names = BTreeSet::new();
            for field in &output_columns {
                self.check_control()?;
                if let Some(name) = &field.field_name
                    && !names.insert(name.to_lowercase())
                {
                    return Err(AnalyzeError::duplicate_column_name(
                        format!(
                            "Duplicate name of table function proper column: {}",
                            name.to_lowercase()
                        ),
                        span,
                    ));
                }
            }
        }
        for field in &output_columns {
            self.check_control()?;
            if !field.is_internal {
                scope.add_field(qualifier, field);
            }
        }
        scope.mark_table_function_name_collisions();
        Ok((
            Relation::Subquery {
                query: ast::AstBox::new(query),
                output_columns,
                alias: qualifier.unwrap_or_default().to_owned(),
            },
            scope,
        ))
    }

    // A group names at least two arguments. The sole row input can only
    // be referenced twice or be accompanied by an unknown argument.
    fn invalid_copartition(
        &self,
        input_name: &[ast::Ident],
        group: &[ast::ObjectName],
        span: Span,
    ) -> AnalyzeError {
        let mut seen = false;
        for reference in group {
            let parts = &reference.parts;
            let name = parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            if parts.len() > input_name.len()
                || !parts
                    .iter()
                    .rev()
                    .zip(input_name.iter().rev())
                    .all(|(a, b)| a.value.eq_ignore_ascii_case(&b.value))
            {
                if parts.len() == 1 && self.current_database.is_empty() {
                    return AnalyzeError::at(
                        AnalyzeErrorKind::MissingSchemaName,
                        "Schema must be specified when session schema is not set",
                        reference.span,
                    );
                }
                return AnalyzeError::at(
                    AnalyzeErrorKind::InvalidCopartitioning,
                    format!("No table argument found for name: {name}"),
                    reference.span,
                );
            }
            if seen {
                return AnalyzeError::at(
                    AnalyzeErrorKind::InvalidCopartitioning,
                    format!("Multiple references to table argument: {name} in COPARTITION clause"),
                    reference.span,
                );
            }
            seen = true;
        }
        AnalyzeError::at(
            AnalyzeErrorKind::InvalidCopartitioning,
            "COPARTITION requires multiple table arguments",
            span,
        )
    }
}
