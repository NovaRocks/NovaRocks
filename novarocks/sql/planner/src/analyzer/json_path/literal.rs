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

use std::borrow::Cow;

use novarocks_constant_contract::ConstantValue;
use novarocks_expression::typing::{
    LiteralEmission, LiteralSyntax, NodeShape, NodeTyping, TypingContext, TypingError, type_node,
};
use novarocks_sql_parser::json_path::{NumberKind, PathNode, Step, decode_path_string_observed};
use novarocks_sql_parser::{Span, ast};
use novarocks_type_contract::CompileCheckpoints;

use super::{PathAnalysisError, PathDiagnosticKind, diagnostic};

pub(super) fn decode_string<'a>(
    source: &'a str,
    span: Span,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Cow<'a, str>, PathAnalysisError> {
    Ok(decode_path_string_observed(source, span, || work.step())?)
}

pub(super) fn analyze(
    source: &ast::JsonPathString,
    node: &PathNode,
    typing: &TypingContext<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ConstantValue, PathAnalysisError> {
    let text;
    let syntax = match node.step {
        Step::Boolean(value) => LiteralSyntax::Boolean(value),
        Step::String(span) => {
            text = decode_string(&source.value, span, work)?;
            LiteralSyntax::String(&text)
        }
        Step::Number {
            magnitude,
            negative,
            kind,
        } => {
            let digits = &source.value[magnitude.start()..magnitude.end()];
            text = if negative {
                Cow::Owned(format!("-{digits}"))
            } else {
                Cow::Borrowed(digits)
            };
            work.flush()?;
            match kind {
                NumberKind::Integer => LiteralSyntax::Integer(text.parse().map_err(|_| {
                    diagnostic(
                        PathDiagnosticKind::Syntax,
                        // Trino's signed LongLiteral parser reports numeric
                        // overflow at its fixed query origin. The decoded
                        // operand span remains available to the caller.
                        Span::new(0, 1),
                        Some(node.span),
                        format!("Invalid numeric literal: {text}"),
                    )
                })?),
                NumberKind::Decimal => LiteralSyntax::Decimal(&text),
                NumberKind::Double => LiteralSyntax::Double(text.parse().map_err(|_| {
                    diagnostic(
                        PathDiagnosticKind::InvalidLiteral,
                        source.span,
                        Some(node.span),
                        "Invalid double literal in JSON path",
                    )
                })?),
            }
        }
        _ => unreachable!("path literal syntax"),
    };

    let result = type_node(
        typing,
        NodeShape::OrdinaryExecutionLiteral(syntax),
        &[],
        work,
    )
    .map_err(|error| match error {
        TypingError::Control(error) => PathAnalysisError::Control(error),
        error => PathAnalysisError::LiteralTyping(error, source.span),
    })?;
    match result {
        NodeTyping::Literal(LiteralEmission::Direct(literal)) => Ok(literal.constant),
        _ => unreachable!("ordinary JSON path literal emits a direct checked value"),
    }
}
