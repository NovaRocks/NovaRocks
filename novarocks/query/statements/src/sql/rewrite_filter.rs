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

//! Lower only predicates with complete column domains. The connector must
//! independently prove that these domains select entire files.
use crate::session_error::QueryServiceError;
use novarocks_connector_api::connector::{
    ConnectorRewriteFilter as Filter, RewriteComparison as Op,
};
use novarocks_connector_types::ConnectorValue as Value;
use novarocks_scalar_types::TemporalValue;
use novarocks_sql_parser::ast::{
    ComparisonOperator as C, Expr, LiteralKind, LogicalOperator, Predicate, UnaryOperator,
};

pub fn lower(source: &str, expression: &Expr) -> Result<Vec<Filter>, QueryServiceError> {
    let mut filters = Vec::new();
    let mut stack = vec![expression];
    while let Some(expr) = stack.pop() {
        let rejected = || {
            super::trino_admission::unsupported_statement_detail(
            source, expr.span(), "Connector cannot handle provided WHERE expression for OPTIMIZE without row filtering".into())
        };
        match expr {
            Expr::Logical(logical) if logical.operator == LogicalOperator::And => {
                stack.extend(logical.terms.iter().rev())
            }
            Expr::Literal(literal) if literal.kind == LiteralKind::Boolean(true) => (),
            Expr::Literal(literal)
                if literal.kind == LiteralKind::Boolean(false)
                    || literal.kind == LiteralKind::Null =>
            {
                filters.push(Filter::None)
            }
            Expr::Predicated(term) => {
                let column = |input: &Expr| match input {
                    Expr::Identifier(id) => Some(id.value.to_lowercase()),
                    _ => None,
                };
                let left = column(&term.value);
                match &term.predicate {
                    Predicate::Comparison(c) => {
                        let (column, value, reverse) = if let Some(name) = left {
                            (name, scalar(&c.right), false)
                        } else {
                            (
                                column(&c.right).ok_or_else(rejected)?,
                                scalar(&term.value),
                                true,
                            )
                        };
                        let operation = match (c.operator, reverse) {
                            (C::Equal, _) => Op::Eq,
                            (C::NotEqual, _) => Op::Ne,
                            (C::LessThan, false) | (C::GreaterThan, true) => Op::Lt,
                            (C::LessThanOrEqual, false) | (C::GreaterThanOrEqual, true) => Op::Le,
                            (C::GreaterThan, false) | (C::LessThan, true) => Op::Gt,
                            (C::GreaterThanOrEqual, false) | (C::LessThanOrEqual, true) => Op::Ge,
                        };
                        filters.push(Filter::Compare {
                            column,
                            operation,
                            value: value.ok_or_else(rejected)?,
                        });
                    }
                    Predicate::IsNull(test) => filters.push(Filter::IsNull {
                        column: left.ok_or_else(rejected)?,
                        negated: test.negated,
                    }),
                    Predicate::In(items) if !items.negated => {
                        let Expr::InList(list) = &items.value_list else {
                            return Err(rejected());
                        };
                        filters.push(Filter::In {
                            column: left.ok_or_else(rejected)?,
                            values: list
                                .values
                                .iter()
                                .map(scalar)
                                .collect::<Option<_>>()
                                .ok_or_else(rejected)?,
                        });
                    }
                    Predicate::Between(range) if !range.negated && range.symmetry.is_none() => {
                        let column = left.ok_or_else(rejected)?;
                        for (operation, bound) in [(Op::Ge, &range.min), (Op::Le, &range.max)] {
                            filters.push(Filter::Compare {
                                column: column.clone(),
                                operation,
                                value: scalar(bound).ok_or_else(rejected)?,
                            });
                        }
                    }
                    _ => return Err(rejected()),
                }
            }
            _ => return Err(rejected()),
        }
    }
    Ok(filters)
}

fn scalar(expr: &Expr) -> Option<Value> {
    let (literal, sign) = match expr {
        Expr::Literal(literal) => (literal, None),
        Expr::Unary(unary) => {
            let Expr::Literal(literal) = &*unary.expression else {
                return None;
            };
            (literal, Some(unary.operator))
        }
        _ => return None,
    };
    Some(match (&literal.kind, sign) {
        (LiteralKind::Long { parsed_value, .. }, None | Some(UnaryOperator::Plus)) => {
            Value::BigInt(*parsed_value)
        }
        (LiteralKind::Long { parsed_value, .. }, Some(UnaryOperator::Minus)) => {
            Value::BigInt(parsed_value.checked_neg()?)
        }
        (LiteralKind::Boolean(value), None) => Value::Boolean(*value),
        (LiteralKind::String(value), None) => Value::Varchar(value.as_str().into()),
        (LiteralKind::Generic(generic), None) if generic.type_name.eq_ignore_ascii_case("date") => {
            let day = chrono::NaiveDate::parse_from_str(&generic.value, "%Y-%m-%d").ok()?;
            Value::Date(
                day.signed_duration_since(chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?)
                    .num_days()
                    .try_into()
                    .ok()?,
            )
        }
        (LiteralKind::Generic(generic), None)
            if generic.type_name.eq_ignore_ascii_case("timestamp") =>
        {
            let parsed =
                novarocks_functions::temporal_value::parse_timestamp_literal(&generic.value)
                    .ok()?;
            match parsed.value {
                TemporalValue::TimestampWithTimeZone { instant, .. }
                    if instant.picoseconds_of_microsecond() == 0 =>
                {
                    Value::TimestampTzMicros(instant.micros())
                }
                TemporalValue::Timestamp(instant) if instant.picoseconds_of_microsecond() == 0 => {
                    Value::TimestampMicros(instant.micros())
                }
                _ => return None,
            }
        }
        _ => return None,
    })
}
