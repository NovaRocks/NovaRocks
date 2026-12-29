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

//! The text that names a pivot column after its value.
//!
//! Trino formats the value expression. That text differs from the SQL that our
//! printer writes in letter case and parentheses only.

use novarocks_sql_parser::ast::{self, Expr, LiteralKind, Predicate};
use novarocks_sql_parser::printer::{self, PrintError};

#[recursive::recursive]
pub(super) fn label(value: &Expr) -> Result<String, PrintError> {
    Ok(match value {
        Expr::Literal(value) => literal(value)?,
        Expr::Unary(value) => {
            let operand = label(&value.expression)?;
            match value.operator {
                ast::UnaryOperator::Not => format!("(NOT {operand})"),
                ast::UnaryOperator::Plus => format!("+{operand}"),
                ast::UnaryOperator::Minus if operand.starts_with('(') => format!("-{operand}"),
                ast::UnaryOperator::Minus => format!("-({operand})"),
            }
        }
        Expr::Binary(value) => {
            let operator = match value.operator {
                ast::BinaryOperator::Add => "+",
                ast::BinaryOperator::Subtract => "-",
                ast::BinaryOperator::Multiply => "*",
                ast::BinaryOperator::Divide => "/",
                ast::BinaryOperator::Modulo => "%",
            };
            format!(
                "({} {operator} {})",
                label(&value.left)?,
                label(&value.right)?
            )
        }
        Expr::Logical(value) => format!(
            "({})",
            labels(
                &value.terms,
                match value.operator {
                    ast::LogicalOperator::And => " AND ",
                    ast::LogicalOperator::Or => " OR ",
                },
            )?
        ),
        Expr::Predicated(value) => {
            format!(
                "({} {})",
                label(&value.value)?,
                predicate(&value.predicate)?
            )
        }
        Expr::InList(value) => format!("({})", labels(&value.values, ", ")?),
        Expr::Cast(value) => format!(
            "{}({} AS {})",
            if value.safe { "TRY_CAST" } else { "CAST" },
            label(&value.expression)?,
            data_type(&value.data_type)?
        ),
        Expr::FunctionCall(call) if is_plain(call) => {
            let mut arguments = Vec::with_capacity(call.arguments.len());
            for argument in &call.arguments {
                arguments.push(label(&argument.value)?);
            }
            format!(
                "{}({})",
                printer::print_object_name(&call.name),
                arguments.join(", ")
            )
        }
        Expr::Format(value) => format!("format({})", labels(&value.arguments, ", ")?),
        Expr::Coalesce(value) => format!("COALESCE({})", labels(&value.operands, ", ")?),
        Expr::NullIf(value) => {
            format!(
                "NULLIF({}, {})",
                label(&value.first)?,
                label(&value.second)?
            )
        }
        Expr::Try(value) => format!("TRY({})", label(&value.inner)?),
        Expr::If(value) => {
            let mut text = format!(
                "IF({}, {}",
                label(&value.condition)?,
                label(&value.true_value)?
            );
            if let Some(value) = &value.false_value {
                text = format!("{text}, {}", label(value)?);
            }
            text + ")"
        }
        Expr::SearchedCase(value) => case(None, &value.when_clauses, value.default_value.as_ref())?,
        Expr::SimpleCase(value) => case(
            Some(&value.operand),
            &value.when_clauses,
            value.default_value.as_ref(),
        )?,
        Expr::Row(value) => {
            let mut fields = Vec::with_capacity(value.fields.len());
            for field in &value.fields {
                let mut text = label(&field.expression)?;
                if let Some(name) = &field.name {
                    text = format!("{text} AS {}", identifier(name)?);
                }
                fields.push(text);
            }
            format!("ROW({})", fields.join(", "))
        }
        Expr::Array(value) => format!("ARRAY[{}]", labels(&value.values, ",")?),
        Expr::Subscript(value) => format!("{}[{}]", label(&value.base)?, label(&value.index)?),
        Expr::Dereference(value) => match &value.field {
            Some(field) => format!("{}.{}", label(&value.base)?, identifier(field)?),
            None => format!("{}.*", label(&value.base)?),
        },
        Expr::Lambda(value) => {
            let mut names = Vec::with_capacity(value.arguments.len());
            for argument in &value.arguments {
                names.push(identifier(&argument.name)?);
            }
            format!("({}) -> {}", names.join(", "), label(&value.body)?)
        }
        // Keywords that Trino writes in lower case.
        Expr::CurrentDate(_)
        | Expr::CurrentTime(_)
        | Expr::CurrentTimestamp(_)
        | Expr::LocalTime(_)
        | Expr::LocalTimestamp(_) => printer::print_expression(value)?.to_ascii_lowercase(),
        _ => printer::print_expression(value)?,
    })
}

fn labels(values: &[Expr], separator: &str) -> Result<String, PrintError> {
    Ok(values
        .iter()
        .map(label)
        .collect::<Result<Vec<_>, _>>()?
        .join(separator))
}

fn identifier(name: &ast::Ident) -> Result<String, PrintError> {
    printer::print_expression(&Expr::Identifier(name.clone()))
}

/// Whether a call holds only its name and arguments.
fn is_plain(call: &ast::FunctionCall) -> bool {
    !call.arguments.is_empty()
        && !call.distinct
        && call.order_by.is_none()
        && call.filter.is_none()
        && call.null_treatment.is_none()
        && call.window.is_none()
        && call.processing_mode.is_none()
        && call
            .arguments
            .iter()
            .all(|argument| argument.name.is_none())
}

fn literal(value: &ast::Literal) -> Result<String, PrintError> {
    Ok(match &value.kind {
        LiteralKind::Null => "null".to_owned(),
        LiteralKind::Boolean(value) => value.to_string(),
        LiteralKind::Double(value) => format!("{:E}", value.get()),
        LiteralKind::Interval(interval) => {
            // Trino writes the sign without a space.
            let text = printer::print_literal(value)?;
            match interval.sign {
                ast::IntervalSign::Negative => text.replacen("INTERVAL - ", "INTERVAL -", 1),
                ast::IntervalSign::Positive => text,
            }
        }
        _ => printer::print_literal(value)?,
    })
}

fn predicate(value: &Predicate) -> Result<String, PrintError> {
    let not = |negated: bool| if negated { "NOT " } else { "" };
    Ok(match value {
        Predicate::Comparison(value) => {
            let operator = match value.operator {
                ast::ComparisonOperator::Equal => "=",
                ast::ComparisonOperator::NotEqual => "<>",
                ast::ComparisonOperator::LessThan => "<",
                ast::ComparisonOperator::LessThanOrEqual => "<=",
                ast::ComparisonOperator::GreaterThan => ">",
                ast::ComparisonOperator::GreaterThanOrEqual => ">=",
            };
            format!("{operator} {}", label(&value.right)?)
        }
        Predicate::DistinctFrom(value) => format!(
            "IS {}DISTINCT FROM {}",
            not(value.negated),
            label(&value.right)?
        ),
        Predicate::Between(value) => format!(
            "{}BETWEEN {}{} AND {}",
            not(value.negated),
            match value.symmetry {
                Some(ast::BetweenSymmetry::Symmetric) => "SYMMETRIC ",
                Some(ast::BetweenSymmetry::Asymmetric) => "ASYMMETRIC ",
                None => "",
            },
            label(&value.min)?,
            label(&value.max)?
        ),
        Predicate::BooleanTest(value) => format!(
            "IS {}{}",
            not(value.negated),
            match value.truth_value {
                ast::TruthValue::True => "TRUE",
                ast::TruthValue::False => "FALSE",
                ast::TruthValue::Unknown => "UNKNOWN",
            }
        ),
        Predicate::IsNull(value) => format!("IS {}NULL", not(value.negated)),
        Predicate::Like(value) => {
            let text = format!("{}LIKE {}", not(value.negated), label(&value.pattern)?);
            match &value.escape {
                Some(escape) => format!("{text} ESCAPE {}", label(escape)?),
                None => text,
            }
        }
        Predicate::In(value) => format!("{}IN {}", not(value.negated), label(&value.value_list)?),
        Predicate::Overlaps(value) => format!("OVERLAPS {}", label(&value.right)?),
        // These two hold a subquery, which no pivot value can.
        Predicate::QuantifiedComparison(_) | Predicate::Match(_) => {
            return Err(PrintError::Unrepresentable {
                fact: "a subquery in the name of a column",
            });
        }
    })
}

fn case(
    operand: Option<&Expr>,
    clauses: &[ast::WhenClause],
    default: Option<&Expr>,
) -> Result<String, PrintError> {
    let mut text = "(CASE".to_owned();
    if let Some(operand) = operand {
        text = format!("{text} {}", label(operand)?);
    }
    for clause in clauses {
        let matched = match &clause.match_value {
            ast::WhenMatch::Operand(value) => label(value)?,
            ast::WhenMatch::Partial(value) => predicate(value)?,
        };
        text = format!("{text} WHEN {matched} THEN {}", label(&clause.result)?);
    }
    if let Some(value) = default {
        text = format!("{text} ELSE {}", label(value)?);
    }
    Ok(text + " END)")
}

#[recursive::recursive]
fn data_type(value: &ast::TypeName) -> Result<String, PrintError> {
    Ok(match &value.kind {
        // Trino keeps the letter case of a type name except for these keywords.
        ast::TypeKind::DateTime(_) => printer::print_type(value)?.to_ascii_lowercase(),
        ast::TypeKind::Generic(generic) if !generic.arguments.is_empty() => {
            let mut arguments = Vec::with_capacity(generic.arguments.len());
            for argument in &generic.arguments {
                arguments.push(match argument {
                    ast::DataTypeParameter::Numeric(value) => value.spelling.clone(),
                    ast::DataTypeParameter::Type(value) => data_type(&value.data_type)?,
                });
            }
            format!("{}({})", identifier(&generic.name)?, arguments.join(", "))
        }
        ast::TypeKind::Row(row) => {
            let mut fields = Vec::with_capacity(row.fields.len());
            for field in &row.fields {
                let text = data_type(&field.data_type)?;
                fields.push(match &field.name {
                    Some(name) => format!("{} {text}", identifier(name)?),
                    None => text,
                });
            }
            format!("ROW({})", fields.join(", "))
        }
        _ => printer::print_type(value)?,
    })
}
