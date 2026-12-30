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

use crate::column_value_type::ColumnValueType;
#[cfg(test)]
use arrow::datatypes::DataType;
use novarocks_scalar_types::PureCompileControl;
use novarocks_sql_parser::ast;

use crate::analysis::expr_display::{DisplayOutput, render};
use crate::analysis::scalar_effects::as_analyze_error;
use crate::analyze_error::AnalyzeError;
use crate::compiler::SqlCompileError;

/// Preserve the authored domain while changing a scope's null padding.
pub(super) fn with_nullability(
    ty: novarocks_scalar_types::FunctionValueType,
    nullable: bool,
) -> novarocks_scalar_types::FunctionValueType {
    ty.with_nullable(nullable)
        .expect("validated value root nullability transform")
}

/// A read-only SQL spelling projection of the sole value-domain identity.
#[cfg(test)]
pub(crate) fn sql_logical_projection(
    logical: novarocks_scalar_types::ValueLogicalType,
) -> Option<novarocks_catalog_types::schema::SqlType> {
    use novarocks_catalog_types::schema::SqlType as S;
    use novarocks_scalar_types::ValueLogicalType as V;
    match logical {
        V::Json => Some(S::Json),
        V::Number => Some(S::Number),
        V::JsonPath => Some(S::JsonPath),
        V::Variant => Some(S::Variant),
        V::LargeInt => Some(S::LargeInt),
        V::Uuid => Some(S::Uuid),
        V::IpAddress => Some(S::IpAddress),
        V::Object => Some(S::Object),
        V::Percentile => Some(S::Percentile),
        V::HyperLogLog => Some(S::HyperLogLog),
        V::QDigestBigint => Some(S::QDigestBigint),
        V::QDigestReal => Some(S::QDigestReal),
        V::QDigestDouble => Some(S::QDigestDouble),
        V::TDigest => Some(S::TDigest),
        V::SetDigest => Some(S::SetDigest),
        V::Color => Some(S::Color),
        V::Physical => None,
    }
}

enum ColumnProjectionError {
    Source(crate::column_value_type::ColumnValueTypeError),
    Control(novarocks_scalar_types::CompileControlError),
}
impl From<crate::column_value_type::ColumnValueTypeError> for ColumnProjectionError {
    fn from(error: crate::column_value_type::ColumnValueTypeError) -> Self {
        Self::Source(error)
    }
}
impl From<novarocks_scalar_types::ValueTypeError> for ColumnProjectionError {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Source(error.into())
    }
}

/// Catalog declaration validation borrows the original request's control.
pub(super) fn column_value_type(
    column: &novarocks_catalog_types::schema::ColumnDef,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<novarocks_scalar_types::FunctionValueType, AnalyzeError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
    )
    .map_err(AnalyzeError::control)?;
    let result = column
        .declared_value_type_observed(|| work.step().map_err(ColumnProjectionError::Control))
        .map_err(|error| match error {
            ColumnProjectionError::Control(error) => AnalyzeError::control(error),
            ColumnProjectionError::Source(error) => {
                AnalyzeError::internal(format!("invalid catalog column `{}`: {error}", column.name))
            }
        });
    if result
        .as_ref()
        .err()
        .is_some_and(|error| error.control_error().is_some())
    {
        return result;
    }
    work.finish().map_err(AnalyzeError::control)?;
    result
}

pub(super) fn validate_value_type(
    ty: &novarocks_scalar_types::FunctionValueType,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(), AnalyzeError> {
    use novarocks_functions::KernelFailure;
    use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, CompilePhase};
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)
        .map_err(AnalyzeError::control)?;
    let result = novarocks_functions::validate_function_value_type_observed(ty, &mut work).map_err(
        |error| match error {
            KernelFailure::Cancelled => AnalyzeError::control(CompileControlError::Cancelled),
            KernelFailure::DeadlineExceeded => {
                AnalyzeError::control(CompileControlError::DeadlineExceeded)
            }
            KernelFailure::ResourceExhausted => {
                AnalyzeError::control(CompileControlError::ResourceExhausted)
            }
            error => AnalyzeError::internal(error.to_string()),
        },
    );
    if result
        .as_ref()
        .err()
        .is_some_and(|error| error.control_error().is_some())
    {
        return result;
    }
    work.finish().map_err(AnalyzeError::control)?;
    result
}

/// Keep the SQL value-type admission at the common assignment boundary.
pub(super) fn assignment_common_value_type(
    left: &novarocks_scalar_types::FunctionValueType,
    right: &novarocks_scalar_types::FunctionValueType,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<novarocks_scalar_types::FunctionValueType, AnalyzeError> {
    use novarocks_scalar_types::{AssignmentCommonTypeError, CompileCheckpoints, CompilePhase};

    validate_value_type(left, control)?;
    validate_value_type(right, control)?;
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)
        .map_err(AnalyzeError::control)?;
    let result = novarocks_scalar_types::assignment_common_value_type(left, right, &mut work);
    work.finish_result(result, AssignmentCommonTypeError::Control)
        .map_err(|error| match error {
            AssignmentCommonTypeError::Control(cause) => AnalyzeError::control(cause),
            error @ AssignmentCommonTypeError::IncompatibleShape(_) => {
                AnalyzeError::type_mismatch(error.to_string(), novarocks_sql_parser::SYNTHETIC)
            }
            error => AnalyzeError::internal(error.to_string()),
        })
}

/// Resolve a CAST or typed source declaration under the original analysis control.
pub(super) fn sql_type_to_value_type(
    sql_type: &ast::TypeName,
    nullable: bool,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<novarocks_scalar_types::FunctionValueType, AnalyzeError> {
    novarocks_expression::typing::declaration::resolve_trino_type(sql_type, nullable, control)
        .map_err(type_declaration_error)
}

pub(super) fn type_declaration_error(
    error: novarocks_expression::typing::declaration::TypeDeclarationError,
) -> AnalyzeError {
    use novarocks_expression::typing::declaration::TypeDeclarationProblem;

    match error.problem {
        TypeDeclarationProblem::UnknownType | TypeDeclarationProblem::InvalidParameters => {
            AnalyzeError::type_mismatch(error.to_string(), error.span)
        }
        TypeDeclarationProblem::InvalidDecimalParameters => {
            AnalyzeError::invalid_type_argument(error.to_string(), error.span)
        }
        TypeDeclarationProblem::Unsupported => {
            AnalyzeError::unsupported_expression(error.to_string(), error.span)
        }
        TypeDeclarationProblem::Control => {
            AnalyzeError::control(error.control.expect("original type declaration control"))
        }
    }
}

#[cfg(test)]
pub(super) fn sql_type_to_arrow(sql_type: &ast::TypeName) -> Result<DataType, AnalyzeError> {
    sql_type_to_value_type(
        sql_type,
        true,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .map(|value| value.data_type().clone())
}

// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Expression display name
// ---------------------------------------------------------------------------

pub(super) fn expr_display_name(
    expr: &ast::Expr,
    control: &dyn PureCompileControl,
) -> Result<String, AnalyzeError> {
    render(control, |out| write_name(expr, out)).map_err(as_analyze_error)
}

type Display = Result<(), SqlCompileError>;

#[recursive::recursive]
fn write_name(expr: &ast::Expr, out: &mut DisplayOutput<'_, '_>) -> Display {
    out.step()?;
    match expr {
        ast::Expr::Literal(literal) => out.append(&format_literal_display_name(literal)),
        ast::Expr::Identifier(ident) => out.append(&ident.value),
        ast::Expr::Dereference(node) => match &node.field {
            Some(field) if pure_identifier_chain(&node.base).is_some() => out.append(&field.value),
            _ => write_path(expr, out),
        },
        ast::Expr::Subscript(node) => write_subscript(&node.base, &node.index, out),
        ast::Expr::Array(array) => {
            out.append("[")?;
            write_list(&array.values, write_name, out)?;
            out.append("]")
        }
        ast::Expr::Lambda(lambda) => {
            let single = lambda.arguments.len() == 1;
            if !single {
                out.append("(")?;
            }
            for (index, argument) in lambda.arguments.iter().enumerate() {
                if index > 0 {
                    out.append(", ")?;
                }
                out.append(&argument.name.value)?;
            }
            out.append(if single { " -> " } else { ") -> " })?;
            write_path(&lambda.body, out)
        }
        ast::Expr::GroupingOperation(node) => {
            write_control_call("grouping", &node.grouping_columns, out)
        }
        ast::Expr::Trim(node) if node.trim_character.is_none() => {
            let name = match node.specification {
                ast::TrimSpecification::Both => "trim",
                ast::TrimSpecification::Leading => "ltrim",
                ast::TrimSpecification::Trailing => "rtrim",
            };
            write_control_call(name, [&node.trim_source], out)
        }
        ast::Expr::If(node) => write_control_call(
            "if",
            [&node.condition, &node.true_value]
                .into_iter()
                .chain(node.false_value.iter()),
            out,
        ),
        ast::Expr::NullIf(node) => write_control_call("nullif", [&node.first, &node.second], out),
        ast::Expr::Coalesce(node) => write_control_call("coalesce", &node.operands, out),
        ast::Expr::Try(node) => write_control_call("try", [&node.inner], out),
        ast::Expr::Format(node) => write_control_call("format", &node.arguments, out),
        ast::Expr::ArrayWildcardSubscript(_) | ast::Expr::Extract(_) => {
            out.append(&crate::parser::expression_for_diagnostic(expr))
        }
        ast::Expr::FunctionCall(function)
            if function.processing_mode.is_some()
                || function
                    .arguments
                    .iter()
                    .any(|argument| argument.name.is_some()) =>
        {
            out.append(&crate::parser::expression_for_diagnostic(expr))
        }
        ast::Expr::FunctionCall(function) => write_function(function, out),
        ast::Expr::Predicated(node) => write_predicated(expr, node, out),
        ast::Expr::Cast(cast) => {
            if type_name_is(&cast.data_type, "array")
                && matches!(&cast.expression, ast::Expr::Array(_))
            {
                return write_name(&cast.expression, out);
            }
            out.append("CAST(")?;
            write_operand(&cast.expression, out)?;
            out.append(" AS ")?;
            out.append(&format_cast_type_for_expression(
                &cast.data_type,
                &cast.expression,
            ))?;
            out.append(")")
        }
        ast::Expr::Binary(binary) => {
            write_operand(&binary.left, out)?;
            out.append(" ")?;
            out.append(binary_operator_display(binary.operator))?;
            out.append(" ")?;
            write_operand(&binary.right, out)
        }
        ast::Expr::Logical(logical) => write_logical(logical, out),
        ast::Expr::InList(list) => {
            out.append("(")?;
            write_list(&list.values, write_operand, out)?;
            out.append(")")
        }
        other => write_diagnostic(other, out),
    }
}

/// The printer's text for a shape that has no display spelling of its own.
fn write_diagnostic(expr: &ast::Expr, out: &mut DisplayOutput<'_, '_>) -> Display {
    out.append(&lowercase_leading_keyword(
        &crate::parser::expression_for_diagnostic(expr),
    ))
}

fn write_list<'a>(
    items: impl IntoIterator<Item = &'a ast::Expr>,
    write: fn(&ast::Expr, &mut DisplayOutput<'_, '_>) -> Display,
    out: &mut DisplayOutput<'_, '_>,
) -> Display {
    for (index, item) in items.into_iter().enumerate() {
        if index > 0 {
            out.append(", ")?;
        }
        write(item, out)?;
    }
    Ok(())
}

fn write_subscript(
    base: &ast::Expr,
    index: &ast::Expr,
    out: &mut DisplayOutput<'_, '_>,
) -> Display {
    write_path(base, out)?;
    out.append("[")?;
    write_name(index, out)?;
    out.append("]")
}

/// Output names keep the existing adjacent-pair grouping: neighbours are
/// paired level by level until at most two groups remain. A group at level
/// `h` starts at a multiple of `2^h` and is parenthesized when it has a
/// second half. Syntax and source terms stay flat.
fn write_logical(logical: &ast::LogicalExpr, out: &mut DisplayOutput<'_, '_>) -> Display {
    let separator = match logical.operator {
        ast::LogicalOperator::And => " AND ",
        ast::LogicalOperator::Or => " OR ",
    };
    let count = logical.terms.len();
    let mut top = 1;
    while count.div_ceil(top) > 2 {
        top *= 2;
    }
    for (index, term) in logical.terms.iter().enumerate() {
        if index > 0 {
            out.append(separator)?;
        }
        let mut width = top;
        while width > 1 {
            if index % width == 0 && index + width / 2 < count {
                out.append("(")?;
            }
            width /= 2;
        }
        write_operand(term, out)?;
        let next = index + 1;
        let mut width = 2;
        while width <= top {
            let start = index - index % width;
            if (next % width == 0 || next == count) && start + width / 2 < count {
                out.append(")")?;
            }
            width *= 2;
        }
    }
    Ok(())
}

fn pure_identifier_chain(expr: &ast::Expr) -> Option<ast::IdentifierChain<'_>> {
    ast::identifier_chain_observed(expr, |_| Ok::<(), std::convert::Infallible>(()))
        .unwrap_or_else(|never| match never {})
}

/// Like [`write_name`], but a qualified column keeps its whole path.
#[recursive::recursive]
fn write_path(expr: &ast::Expr, out: &mut DisplayOutput<'_, '_>) -> Display {
    if let Some(chain) = pure_identifier_chain(expr) {
        let mut parts = chain.iter_rev().collect::<Vec<_>>();
        parts.reverse();
        for (index, part) in parts.into_iter().enumerate() {
            if index > 0 {
                out.append(".")?;
            }
            out.append(&part.value)?;
        }
        return Ok(());
    }
    // The base of an impure chain is impure as well, so the fields are peeled
    // once instead of testing every prefix again.
    let mut fields = Vec::new();
    let mut base = expr;
    while let ast::Expr::Dereference(node) = base
        && let Some(field) = &node.field
    {
        out.step()?;
        fields.push(field);
        base = &node.base;
    }
    match base {
        ast::Expr::Dereference(_) => out.append(&crate::parser::expression_for_diagnostic(base))?,
        _ => write_name(base, out)?,
    }
    for field in fields.into_iter().rev() {
        out.append(".")?;
        out.append(&field.value)?;
    }
    Ok(())
}
fn format_literal_display_name(literal: &ast::Literal) -> String {
    match &literal.kind {
        ast::LiteralKind::String(value) => format!("'{}'", value.replace('\'', "''")),
        ast::LiteralKind::Boolean(true) => "TRUE".to_string(),
        ast::LiteralKind::Boolean(false) => "FALSE".to_string(),
        ast::LiteralKind::Null => "NULL".to_string(),
        ast::LiteralKind::Long { spelling, .. } | ast::LiteralKind::Decimal(spelling) => {
            spelling.clone()
        }
        ast::LiteralKind::Double(value) => value.get().to_string(),
        ast::LiteralKind::Binary(bytes) => format!("X'{}'", hex::encode(bytes)),
        ast::LiteralKind::Generic(_) | ast::LiteralKind::Interval(_) => {
            crate::parser::expression_for_diagnostic(&ast::Expr::Literal(literal.clone()))
        }
    }
}

fn write_operand(expr: &ast::Expr, out: &mut DisplayOutput<'_, '_>) -> Display {
    let bare = match expr {
        ast::Expr::Identifier(_) | ast::Expr::Literal(_) => true,
        ast::Expr::Unary(unary) => {
            unary.operator == ast::UnaryOperator::Minus
                && matches!(unary.expression.as_ref(), ast::Expr::Literal(_))
        }
        _ => pure_identifier_chain(expr).is_some(),
    };
    if bare {
        return write_name(expr, out);
    }
    out.append("(")?;
    write_name(expr, out)?;
    out.append(")")
}

fn write_predicated(
    expression: &ast::Expr,
    node: &ast::PredicatedExpr,
    out: &mut DisplayOutput<'_, '_>,
) -> Display {
    let infix = |operator: &str, right: &ast::Expr, out: &mut DisplayOutput<'_, '_>| {
        write_operand(&node.value, out)?;
        out.append(operator)?;
        write_operand(right, out)
    };
    match &node.predicate {
        ast::Predicate::Comparison(p) => {
            let operator = match p.operator {
                ast::ComparisonOperator::Equal => " = ",
                ast::ComparisonOperator::NotEqual => " != ",
                ast::ComparisonOperator::LessThan => " < ",
                ast::ComparisonOperator::LessThanOrEqual => " <= ",
                ast::ComparisonOperator::GreaterThan => " > ",
                ast::ComparisonOperator::GreaterThanOrEqual => " >= ",
            };
            infix(operator, &p.right, out)
        }
        ast::Predicate::DistinctFrom(p) if p.negated => infix(" <=> ", &p.right, out),
        ast::Predicate::DistinctFrom(p) => {
            out.append("NOT (")?;
            infix(" <=> ", &p.right, out)?;
            out.append(")")
        }
        ast::Predicate::IsNull(p) => {
            write_operand(&node.value, out)?;
            out.append(if p.negated {
                " IS NOT NULL"
            } else {
                " IS NULL"
            })
        }
        ast::Predicate::BooleanTest(p) => {
            write_operand(&node.value, out)?;
            out.append(if p.negated { " IS NOT " } else { " IS " })?;
            out.append(match p.truth_value {
                ast::TruthValue::True => "TRUE",
                ast::TruthValue::False => "FALSE",
                ast::TruthValue::Unknown => "UNKNOWN",
            })
        }
        ast::Predicate::In(p) => {
            let operator = if p.negated { " NOT IN (" } else { " IN (" };
            match &p.value_list {
                ast::Expr::InList(list) => {
                    write_operand(&node.value, out)?;
                    out.append(operator)?;
                    write_list(&list.values, write_operand, out)?;
                    out.append(")")
                }
                ast::Expr::Subquery(subquery) => {
                    write_operand(&node.value, out)?;
                    out.append(operator)?;
                    out.append("((")?;
                    out.append(&crate::parser::query_for_diagnostic(&subquery.query))?;
                    out.append(")))")
                }
                _ => write_diagnostic(expression, out),
            }
        }
        _ => write_diagnostic(expression, out),
    }
}

fn binary_operator_display(operator: ast::BinaryOperator) -> &'static str {
    match operator {
        ast::BinaryOperator::Add => "+",
        ast::BinaryOperator::Subtract => "-",
        ast::BinaryOperator::Multiply => "*",
        ast::BinaryOperator::Divide => "/",
        ast::BinaryOperator::Modulo => "%",
    }
}

fn type_name_is(data_type: &ast::TypeName, expected: &str) -> bool {
    matches!(&data_type.kind, ast::TypeKind::Generic(value) if value.name.value.eq_ignore_ascii_case(expected))
}

fn format_cast_type(data_type: &ast::TypeName) -> String {
    format_type_display(data_type, 0)
}

fn format_cast_type_for_expression(data_type: &ast::TypeName, expression: &ast::Expr) -> String {
    if is_json_parse_call(expression) {
        format_json_cast_type(data_type)
    } else {
        format_cast_type(data_type)
    }
}

fn is_json_parse_call(expression: &ast::Expr) -> bool {
    let ast::Expr::FunctionCall(function) = expression else {
        return false;
    };
    function
        .name
        .parts
        .last()
        .is_some_and(|part| part.value.eq_ignore_ascii_case("json_parse"))
}

fn format_json_cast_type(data_type: &ast::TypeName) -> String {
    format_type_display(data_type, 1)
}

fn numeric_type_argument(data_type: &ast::TypeName, index: usize) -> Option<u64> {
    let ast::TypeKind::Generic(value) = &data_type.kind else {
        return None;
    };
    match value.arguments.get(index) {
        Some(ast::DataTypeParameter::Numeric(value)) => u64::try_from(value.parsed_value).ok(),
        _ => None,
    }
}

fn type_name_argument_as_type(argument: &ast::DataTypeParameter) -> Option<&ast::TypeName> {
    match argument {
        ast::DataTypeParameter::Type(value) => Some(&value.data_type),
        ast::DataTypeParameter::Numeric(_) => None,
    }
}

// These are the established output-column display spellings, not SQL syntax.
// The parser printer remains the owner of reparsable Trino type text.
fn format_type_display(data_type: &ast::TypeName, style: u8) -> String {
    match &data_type.kind {
        ast::TypeKind::Row(row) => {
            let fields = row
                .fields
                .iter()
                .map(|field| {
                    let child =
                        format_type_display(&field.data_type, if style == 0 { 0 } else { 2 });
                    field
                        .name
                        .as_ref()
                        .map(|name| format!("{} {child}", name.value))
                        .unwrap_or(child)
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("struct<{fields}>")
        }
        ast::TypeKind::Generic(generic) => {
            let name = generic.name.value.to_ascii_lowercase();
            let arguments = &generic.arguments;
            match name.as_str() {
                "array" => {
                    let child = arguments
                        .first()
                        .and_then(type_name_argument_as_type)
                        .map(|child| format_type_display(child, style))
                        .unwrap_or_default();
                    format!("{}<{child}>", if style == 2 { "array" } else { "ARRAY" })
                }
                "map" => {
                    let children = arguments
                        .iter()
                        .filter_map(type_name_argument_as_type)
                        .map(|child| format_type_display(child, style))
                        .collect::<Vec<_>>()
                        .join(if style == 2 { ", " } else { "," });
                    format!("{}<{children}>", if style == 2 { "map" } else { "MAP" })
                }
                "tinyint" if style == 2 => "tinyint(4)".into(),
                "smallint" if style == 2 => "smallint(6)".into(),
                "int" | "integer" if style == 2 => "int(11)".into(),
                "bigint" if style == 2 => "bigint(20)".into(),
                "string" if style == 2 => "varchar(65533)".into(),
                "binary" | "varbinary" if style == 2 => "varbinary".into(),
                "decimal" | "dec" | "numeric" | "decimal32" | "decimal64" | "decimal128" => {
                    let precision = numeric_type_argument(data_type, 0).unwrap_or(38);
                    let scale = numeric_type_argument(data_type, 1).unwrap_or(0);
                    format!("{}({precision},{scale})", decimal_kind(precision))
                }
                "tinyint" => "TINYINT".into(),
                "smallint" => "SMALLINT".into(),
                "bigint" => "BIGINT".into(),
                "int" | "integer" => "INT".into(),
                "string" => "VARCHAR(65533)".into(),
                "binary" | "varbinary" => "VARBINARY".into(),
                _ => crate::parser::type_for_diagnostic(data_type),
            }
        }
        _ => crate::parser::type_for_diagnostic(data_type),
    }
}

fn decimal_kind(precision: u64) -> &'static str {
    if precision <= 9 {
        "DECIMAL32"
    } else if precision <= 18 {
        "DECIMAL64"
    } else {
        "DECIMAL128"
    }
}

fn canonical_display_function_name(name: &str) -> String {
    match name.to_ascii_lowercase().as_str() {
        "boolor_agg" => "bool_or".to_string(),
        "booland_agg" | "every" => "bool_and".to_string(),
        "array_agg_distinct" => "array_agg".to_string(),
        "struct" => "row".to_string(),
        other => other.to_string(),
    }
}

fn write_control_call<'a>(
    name: &str,
    arguments: impl IntoIterator<Item = &'a ast::Expr>,
    out: &mut DisplayOutput<'_, '_>,
) -> Display {
    out.append(name)?;
    out.append("(")?;
    write_list(arguments, write_path, out)?;
    out.append(")")
}

fn write_function(function: &ast::FunctionCall, out: &mut DisplayOutput<'_, '_>) -> Display {
    let start = out.len();
    let original_name = function
        .name
        .parts
        .last()
        .map(|part| part.value.to_ascii_lowercase())
        .unwrap_or_default();
    let canonical_name = canonical_display_function_name(&original_name);
    if canonical_name == "map" {
        return write_map(function, out);
    }
    if canonical_name == "element_at"
        && let [base, index] = &function.arguments[..]
    {
        return write_subscript(&base.value, &index.value, out);
    }

    out.append(&canonical_name)?;
    out.append("(")?;
    if function.distinct || original_name == "array_agg_distinct" {
        out.append("DISTINCT ")?;
    }
    let null_treatment = function.null_treatment.map(|treatment| match treatment {
        ast::NullTreatment::IgnoreNulls => " ignore nulls",
        ast::NullTreatment::RespectNulls => " respect nulls",
    });
    let treatment_is_argument =
        function_null_treatment_is_argument(&canonical_name, function.arguments.len());
    let arguments_start = out.len();
    for (index, argument) in function.arguments.iter().enumerate() {
        if index > 0 {
            out.append(", ")?;
        }
        write_path(&argument.value, out)?;
        if index == 0
            && treatment_is_argument
            && let Some(treatment) = null_treatment
        {
            out.append(treatment)?;
        }
    }
    if let Some(order_by) = &function.order_by {
        let has_arguments = out.len() > arguments_start;
        let mut first = true;
        for item in &order_by.items {
            if is_constant_function_order_by(item, &function.arguments) {
                continue;
            }
            out.append(match (first, has_arguments) {
                (true, true) => " ORDER BY ",
                (true, false) => "ORDER BY ",
                (false, _) => ", ",
            })?;
            first = false;
            match ordinal_function_argument(&item.sort_key, &function.arguments) {
                Some(argument) => write_path(argument, out)?,
                None => write_name(&item.sort_key, out)?,
            }
            write_ordering(item, out)?;
        }
    }
    out.append(")")?;

    if let Some(filter) = &function.filter {
        out.append(" FILTER (WHERE ")?;
        write_name(filter, out)?;
        out.append(")")?;
    }
    if let Some(treatment) = null_treatment
        && !treatment_is_argument
    {
        out.append(treatment)?;
    }
    if let Some(window) = &function.window {
        out.append(" OVER ")?;
        match window {
            ast::Window::Reference(reference) => out.append(&reference.name.value)?,
            ast::Window::Specification(specification) => write_window(specification, out)?,
        }
    }
    if canonical_name == "typeof" {
        let display = out.split_off(start);
        out.append(&restore_typeof_cast_spelling(display, function))?;
    }
    Ok(())
}

fn restore_typeof_cast_spelling(display: String, function: &ast::FunctionCall) -> String {
    struct CastSpelling {
        canonical: String,
        display: String,
    }

    struct Collector {
        casts: Vec<CastSpelling>,
    }

    impl ast::Visit for Collector {
        fn visit_expr(&mut self, expression: &ast::Expr) {
            if let ast::Expr::Cast(cast) = expression {
                let source = match &cast.data_type.kind {
                    ast::TypeKind::Generic(value) => value.name.value.as_str(),
                    _ => "",
                };
                let canonical = format_cast_type(&cast.data_type);
                let display = match source {
                    // `typeof` has legacy result-header spellings for these
                    // narrow integer casts. Keep that compatibility local to
                    // typeof; ordinary CAST expressions use canonical names.
                    "tinyint" | "smallint" | "bigint" => source.to_string(),
                    _ => canonical.clone(),
                };
                self.casts.push(CastSpelling { canonical, display });
            }
            ast::walk_expr(self, expression);
        }
    }

    let mut collector = Collector { casts: Vec::new() };
    for argument in &function.arguments {
        ast::Visit::visit_expr(&mut collector, &argument.value);
    }
    if collector.casts.is_empty() {
        return display;
    }

    let mut restored = String::with_capacity(display.len());
    let mut remaining = display.as_str();
    for cast in collector.casts {
        let needle = format!(" AS {})", cast.canonical);
        let Some(index) = remaining.find(&needle) else {
            return display;
        };
        restored.push_str(&remaining[..index]);
        restored.push_str(" AS ");
        restored.push_str(&cast.display);
        restored.push(')');
        remaining = &remaining[index + needle.len()..];
    }
    restored.push_str(remaining);
    restored
}

fn function_null_treatment_is_argument(canonical_name: &str, argument_count: usize) -> bool {
    (matches!(canonical_name, "first_value" | "last_value") && argument_count >= 1)
        || (matches!(canonical_name, "lead" | "lag" | "nth_value") && argument_count >= 2)
}

fn write_map(function: &ast::FunctionCall, out: &mut DisplayOutput<'_, '_>) -> Display {
    out.append("map{")?;
    for (index, argument) in function.arguments.iter().enumerate() {
        if index > 0 {
            out.append(if index % 2 == 1 { ":" } else { "," })?;
        }
        write_path(&argument.value, out)?;
    }
    out.append("}")
}

fn is_constant_function_order_by(
    order_by: &ast::SortItem,
    arguments: &[ast::CallArgument],
) -> bool {
    ordinal_function_argument(&order_by.sort_key, arguments)
        .map(is_constant_expr)
        .unwrap_or_else(|| is_constant_expr(&order_by.sort_key))
}

fn ordinal_function_argument<'a>(
    expr: &ast::Expr,
    arguments: &'a [ast::CallArgument],
) -> Option<&'a ast::Expr> {
    let ast::Expr::Literal(ast::Literal {
        kind: ast::LiteralKind::Long {
            parsed_value: position,
            ..
        },
        ..
    }) = expr
    else {
        return None;
    };
    usize::try_from(*position)
        .ok()
        .and_then(|position| arguments.get(position.saturating_sub(1)))
        .map(|argument| &argument.value)
}

fn is_constant_expr(expr: &ast::Expr) -> bool {
    matches!(expr, ast::Expr::Literal(_))
}

/// NULL placement defaults to LAST for every SQL ORDER BY, in either direction.
pub(super) fn sort_item_flags(item: &ast::SortItem) -> (bool, bool) {
    (
        matches!(item.ordering, ast::SortOrdering::Ascending),
        matches!(item.null_ordering, ast::NullOrdering::First),
    )
}

fn write_ordering(item: &ast::SortItem, out: &mut DisplayOutput<'_, '_>) -> Display {
    let ascending = matches!(item.ordering, ast::SortOrdering::Ascending);
    out.append(if ascending { " ASC" } else { " DESC" })?;
    if sort_item_flags(item).1 {
        out.append(" NULLS FIRST")?;
    }
    Ok(())
}

fn write_window(over: &ast::WindowSpecification, out: &mut DisplayOutput<'_, '_>) -> Display {
    let start = out.len();
    out.append("(")?;
    let mut separator = "";
    if let Some(name) = &over.existing_window_name {
        out.append(&name.value)?;
        separator = " ";
    }
    if !over.partition_by.is_empty() {
        out.append(separator)?;
        out.append("PARTITION BY ")?;
        write_list(&over.partition_by, write_name, out)?;
        separator = " ";
    }
    if let Some(order_by) = &over.order_by {
        out.append(separator)?;
        out.append("ORDER BY ")?;
        for (index, item) in order_by.items.iter().enumerate() {
            if index > 0 {
                out.append(", ")?;
            }
            write_name(&item.sort_key, out)?;
            write_ordering(item, out)?;
        }
        separator = " ";
    }
    match &over.window_frame {
        Some(frame) => {
            out.append(separator)?;
            write_window_frame(frame, out)?;
            out.append(")")
        }
        None if out.len() == start + 1 => out.append(")"),
        None => out.append(" )"),
    }
}

fn write_window_frame(frame: &ast::WindowFrame, out: &mut DisplayOutput<'_, '_>) -> Display {
    out.append(match frame.units {
        ast::WindowFrameUnits::Rows => "ROWS ",
        ast::WindowFrameUnits::Range => "RANGE ",
        ast::WindowFrameUnits::Groups => "GROUPS ",
    })?;
    if let Some(end) = &frame.end_bound {
        out.append("BETWEEN ")?;
        write_window_bound(&frame.start_bound, out)?;
        out.append(" AND ")?;
        write_window_bound(end, out)?;
    } else {
        write_window_bound(&frame.start_bound, out)?;
    }
    out.append(match frame.exclusion {
        ast::WindowFrameExclusion::NoOthers => "",
        ast::WindowFrameExclusion::Group => " EXCLUDE GROUP",
        ast::WindowFrameExclusion::CurrentRow => " EXCLUDE CURRENT ROW",
        ast::WindowFrameExclusion::Ties => " EXCLUDE TIES",
    })
}

fn write_window_bound(bound: &ast::WindowFrameBound, out: &mut DisplayOutput<'_, '_>) -> Display {
    let (offset, direction) = match bound {
        ast::WindowFrameBound::CurrentRow(_) => return out.append("CURRENT ROW"),
        ast::WindowFrameBound::Preceding(offset, _) => (offset, " PRECEDING"),
        ast::WindowFrameBound::Following(offset, _) => (offset, " FOLLOWING"),
    };
    match offset {
        Some(offset) => write_name(offset, out)?,
        None => out.append("UNBOUNDED")?,
    }
    out.append(direction)
}

fn lowercase_leading_keyword(display: &str) -> String {
    let Some(paren) = display.find('(') else {
        return display.to_string();
    };
    let prefix = &display[..paren];
    if !prefix.is_empty()
        && prefix
            .chars()
            .all(|character| character.is_ascii_alphabetic())
    {
        format!("{}{}", prefix.to_ascii_lowercase(), &display[paren..])
    } else {
        display.to_string()
    }
}

// ---------------------------------------------------------------------------
// LIMIT / OFFSET extraction
// ---------------------------------------------------------------------------

pub(super) fn query_modifiers(query: &ast::Query) -> Result<&ast::QueryModifiers, AnalyzeError> {
    match query.body.as_ref() {
        ast::SetExpr::Select(select) => {
            if !query.modifiers.is_empty() {
                return Err(AnalyzeError::invalid_query_shape(
                    "direct SELECT modifiers must belong to the query specification",
                    query.span,
                ));
            }
            Ok(&select.modifiers)
        }
        _ => Ok(&query.modifiers),
    }
}

/// Whether nothing can observe the ORDER BY of this layer. Row clauses count by
/// their syntax, so `LIMIT ALL` and `OFFSET 0` keep it. An outer LIMIT does not
/// protect an inner order.
// Design: ADR-0468 (docs/adr/ADR-0468-skip-query-ordering-that-no-reader-observes.md)
pub(super) fn order_by_is_redundant(
    modifiers: &ast::QueryModifiers,
    layer: super::QueryLayer,
) -> bool {
    modifiers.order_by.is_some()
        && layer == super::QueryLayer::Nested
        && modifiers.limit.is_none()
        && modifiers.offset.is_none()
}

pub(super) fn extract_limit(
    modifiers: &ast::QueryModifiers,
    parameters: Option<&crate::compiler::SqlPreparedParameters>,
) -> Result<Option<i64>, AnalyzeError> {
    match &modifiers.limit {
        Some(ast::QueryLimit::Limit(limit)) => match &limit.row_count {
            ast::Expr::AllRows(_) => Ok(None),
            row_count if description_row_count(row_count, parameters) => Ok(None),
            row_count => eval_limit_or_offset(row_count, "LIMIT").map(Some),
        },
        Some(ast::QueryLimit::FetchFirst(fetch)) => match &fetch.row_count {
            None => Ok(Some(1)),
            Some(row_count) if description_row_count(row_count, parameters) => Ok(None),
            Some(row_count) => match eval_limit_or_offset(row_count, "FETCH FIRST")? {
                count @ 1.. => Ok(Some(count)),
                count => Err(AnalyzeError::numeric_out_of_range(
                    format!("FETCH FIRST row count must be positive (actual value: {count})"),
                    fetch.span,
                )),
            },
        },
        None => Ok(None),
    }
}

/// Whether the limit keeps the peers of its last row. Peers are defined by the
/// ORDER BY of the same query, so an ordered input cannot stand in for it.
pub(super) fn limit_keeps_ties(modifiers: &ast::QueryModifiers) -> Result<bool, AnalyzeError> {
    match &modifiers.limit {
        Some(ast::QueryLimit::FetchFirst(fetch)) if fetch.with_ties => {
            if modifiers.order_by.is_none() {
                return Err(AnalyzeError::missing_order_by(
                    "FETCH FIRST WITH TIES clause requires ORDER BY",
                    fetch.span,
                ));
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

pub(super) fn extract_offset(
    modifiers: &ast::QueryModifiers,
    parameters: Option<&crate::compiler::SqlPreparedParameters>,
) -> Result<Option<i64>, AnalyzeError> {
    match &modifiers.offset {
        Some(offset) if description_row_count(&offset.row_count, parameters) => Ok(None),
        Some(offset) => eval_limit_or_offset(&offset.row_count, "OFFSET").map(Some),
        None => Ok(None),
    }
}

fn description_row_count(
    expression: &ast::Expr,
    parameters: Option<&crate::compiler::SqlPreparedParameters>,
) -> bool {
    matches!(expression, ast::Expr::Parameter(parameter) if parameters.is_some_and(
        |parameters| parameters.is_description() && parameters.ordinal(parameter.span).is_some()
    ))
}

fn eval_limit_or_offset(expr: &ast::Expr, keyword: &str) -> Result<i64, AnalyzeError> {
    match expr {
        ast::Expr::Parameter(_) => Err(AnalyzeError::unsupported_expression(
            format!("parameterized {keyword} is not supported"),
            expr.span(),
        )),
        ast::Expr::AllRows(_) => Err(AnalyzeError::unsupported_expression(
            format!("ALL is not supported for {keyword}"),
            expr.span(),
        )),
        ast::Expr::Literal(ast::Literal {
            kind:
                ast::LiteralKind::Long {
                    parsed_value: value,
                    ..
                },
            ..
        }) => Ok(*value),
        _ => Err(AnalyzeError::invalid_argument(
            format!("only constant {keyword} is supported"),
            expr.span(),
        )),
    }
}

/// Evaluate a constant integer expression (literals and simple arithmetic).
#[recursive::recursive]
pub(super) fn eval_const_i64(expr: &ast::Expr) -> Result<i64, AnalyzeError> {
    let value = match expr {
        ast::Expr::Literal(ast::Literal {
            kind:
                ast::LiteralKind::Long {
                    parsed_value: value,
                    ..
                },
            ..
        }) => Some(*value),
        ast::Expr::Unary(unary) if unary.operator == ast::UnaryOperator::Minus => {
            eval_const_i64(&unary.expression)?.checked_neg()
        }
        ast::Expr::Binary(binary) => {
            let left = eval_const_i64(&binary.left)?;
            let right = eval_const_i64(&binary.right)?;
            match binary.operator {
                ast::BinaryOperator::Add => left.checked_add(right),
                ast::BinaryOperator::Subtract => left.checked_sub(right),
                ast::BinaryOperator::Multiply => left.checked_mul(right),
                operator @ (ast::BinaryOperator::Divide | ast::BinaryOperator::Modulo)
                    if right == 0 =>
                {
                    return Err(AnalyzeError::invalid_argument(
                        format!("unsupported operator in constant expression: {operator:?}"),
                        expr.span(),
                    ));
                }
                ast::BinaryOperator::Divide => left.checked_div(right),
                ast::BinaryOperator::Modulo => left.checked_rem(right),
            }
        }
        _ => {
            return Err(AnalyzeError::invalid_literal(
                format!("expected constant integer expression, got: {expr:?}"),
                expr.span(),
            ));
        }
    };
    value.ok_or_else(|| {
        AnalyzeError::numeric_out_of_range(
            "constant integer expression overflows BIGINT",
            expr.span(),
        )
    })
}

#[cfg(test)]
mod tests;
