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

use std::collections::BTreeSet;

use super::property_evaluation::{DdlPropertyConstantError, DdlPropertyConstantPort};
use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_constant_types::ConstantValue;
use novarocks_sql::{
    compiler::RequiredConstantTarget, semantic::command::ProcedureArgumentModeSql,
};
use novarocks_sql_parser::{
    Span,
    ast::{Expr, Ident, Literal, LiteralKind, ObjectName, TrinoCall},
};

use crate::api::{CommandError, CommandErrorKind};

fn argument_mode(call: &TrinoCall) -> Option<ProcedureArgumentModeSql> {
    let Some(first) = call.arguments.first() else {
        return Some(ProcedureArgumentModeSql::Empty);
    };
    let named = first.name.is_some();
    if call
        .arguments
        .iter()
        .any(|argument| argument.name.is_some() != named)
    {
        return None;
    }
    Some(if named {
        ProcedureArgumentModeSql::Named
    } else {
        ProcedureArgumentModeSql::Positional
    })
}

/// Resolve the declared argument slots without reordering evaluation. CALL
/// compares quoted names exactly and folds unquoted names to upper case.
pub(super) fn bind_varchar_arguments(
    call: TrinoCall,
    names: &[&str],
    required: usize,
    error: impl Fn(Span, String) -> QueryServiceError,
) -> Result<Vec<(usize, Expr)>, QueryServiceError> {
    if argument_mode(&call).is_none() {
        return Err(error(
            call.span,
            "Named and positional arguments cannot be mixed".into(),
        ));
    }
    let mut seen = vec![false; names.len()];
    let mut arguments = Vec::with_capacity(names.len());
    for (position, argument) in call.arguments.into_iter().enumerate() {
        let index = match argument.name {
            Some(name) => names
                .iter()
                .position(|&expected| {
                    if name.quoted {
                        name.value == expected
                    } else {
                        name.value.eq_ignore_ascii_case(expected)
                    }
                })
                .ok_or_else(|| {
                    error(
                        argument.span,
                        format!("Unknown argument name: {}", name.value),
                    )
                })?,
            None if position < names.len() => position,
            None => return Err(error(call.span, "Too many arguments for procedure".into())),
        };
        if seen[index] {
            return Err(error(
                argument.span,
                format!("Duplicate procedure argument: {}", names[index]),
            ));
        }
        seen[index] = true;
        arguments.push((index, argument.value));
    }
    if let Some(index) = seen[..required].iter().position(|&present| !present) {
        return Err(error(
            call.span,
            format!("Required procedure argument '{}' is missing", names[index]),
        ));
    }
    Ok(arguments)
}

pub(super) fn evaluate_varchar(
    expression: &Expr,
    constants: &mut impl DdlPropertyConstantPort,
    type_error: impl FnOnce(String) -> QueryServiceError,
) -> Result<ConstantValue, QueryServiceError> {
    constants
        .evaluate(expression, RequiredConstantTarget::Varchar)
        .map_err(|error| match error {
            DdlPropertyConstantError::InvalidValue {
                message,
                cause: None,
            } => type_error(message),
            DdlPropertyConstantError::InvalidValue {
                cause: Some(cause), ..
            } => QueryServiceError::from_failure_cause(cause),
            DdlPropertyConstantError::Failure(error) => error,
        })
}

pub(super) fn utf8(value: &ConstantValue) -> Result<Option<&str>, QueryServiceError> {
    value
        .try_utf8()
        .map_err(|error| QueryServiceError::new(QueryServiceErrorKind::Internal, error.to_string()))
}

/// Arguments retained for registered management and development CALL routes.
/// Literal spelling remains available to domain checks that require it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedMaintenanceCall {
    pub procedure: ObjectName,
    pub arguments: Vec<PreparedMaintenanceArgument>,
    pub argument_mode: ProcedureArgumentModeSql,
    pub span: Span,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedMaintenanceArgument {
    pub name: Option<Ident>,
    pub value: Literal,
    pub span: Span,
}

impl PreparedMaintenanceCall {
    pub fn from_trino(statement: &TrinoCall) -> Result<Self, CommandError> {
        let argument_mode = argument_mode(statement).ok_or_else(|| {
            CommandError::new(
                CommandErrorKind::Invalid,
                "CALL requires only named or only positional procedure arguments",
            )
        })?;
        let mut names = BTreeSet::new();
        for name in statement
            .arguments
            .iter()
            .filter_map(|argument| argument.name.as_ref())
        {
            if !names.insert(name.value.to_ascii_lowercase()) {
                return Err(CommandError::new(
                    CommandErrorKind::Invalid,
                    format!(
                        "CALL requires a unique procedure argument name: `{}`",
                        name.value
                    ),
                ));
            }
        }
        let arguments = statement
            .arguments
            .iter()
            .map(|argument| {
                Ok(PreparedMaintenanceArgument {
                    name: argument.name.clone(),
                    value: prepare_trino_argument(&argument.value).map_err(|message| {
                        CommandError::new(CommandErrorKind::Unsupported, message)
                    })?,
                    span: argument.span,
                })
            })
            .collect::<Result<_, CommandError>>()?;
        Ok(Self {
            procedure: statement.name.clone(),
            arguments,
            argument_mode,
            span: statement.span,
        })
    }
}

fn prepare_trino_argument(value: &Expr) -> Result<Literal, &'static str> {
    let Expr::Literal(literal) = value else {
        return Err("CALL requires literal arguments");
    };
    match literal.kind {
        LiteralKind::Generic(_) | LiteralKind::Interval(_) => {
            Err("typed literals are not supported in command arguments")
        }
        _ => Ok(literal.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_sql_parser::{ast::TrinoStatement, parser};

    fn prepare(sql: &str) -> Result<PreparedMaintenanceCall, CommandError> {
        let TrinoStatement::Call(call) = parser::parse_statement(sql).unwrap() else {
            panic!("expected CALL");
        };
        PreparedMaintenanceCall::from_trino(&call)
    }

    #[test]
    fn named_call_retains_literal_spelling_and_source_spans() {
        let sql = r#"CALL lake.system.proc("table" => 's.t', keep_last => 2)"#;
        let call = prepare(sql).unwrap();
        assert_eq!(
            call.procedure
                .parts
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>(),
            ["lake", "system", "proc"]
        );
        assert_eq!(call.argument_mode, ProcedureArgumentModeSql::Named);
        let [table, keep_last] = call.arguments.as_slice() else {
            panic!("expected two named arguments");
        };
        assert_eq!(table.name.as_ref().unwrap().value, "table");
        assert!(matches!(&table.value.kind, LiteralKind::String(value) if value == "s.t"));
        assert_eq!(
            &sql[table.value.span.start()..table.value.span.end()],
            "'s.t'"
        );
        assert_eq!(keep_last.name.as_ref().unwrap().value, "keep_last");
        assert!(
            matches!(&keep_last.value.kind, LiteralKind::Long { spelling, .. } if spelling == "2")
        );
        assert_eq!(
            &sql[keep_last.span.start()..keep_last.span.end()],
            "keep_last => 2"
        );
    }

    #[test]
    fn unsupported_call_arguments_and_invalid_argument_modes_remain_distinct() {
        for sql in [
            "CALL lake.system.proc(1 + 2)",
            "CALL lake.system.proc(DATE '2026-12-17')",
        ] {
            assert_eq!(
                prepare(sql).unwrap_err().kind(),
                CommandErrorKind::Unsupported,
                "{sql}"
            );
        }
        for sql in [
            "CALL lake.system.proc(x => 1, 2)",
            "CALL lake.system.proc(x => 1, X => 2)",
        ] {
            assert_eq!(
                prepare(sql).unwrap_err().kind(),
                CommandErrorKind::Invalid,
                "{sql}"
            );
        }
    }
}
