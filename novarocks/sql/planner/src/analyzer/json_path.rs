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

//! Freeze SQL's path declarations while leaving scalar operation identities and
//! regex validation with the Functions owner.

mod invocation;
mod literal;

#[cfg(test)]
mod tests;

use std::collections::HashMap;

use arrow::datatypes::DataType;
use novarocks_expression::typing::{TypingContext, TypingError};
use novarocks_function_types::json_path::{
    JsonPathBinary, JsonPathCall, JsonPathCallParts, JsonPathComparison, JsonPathContractError,
    JsonPathInput, JsonPathInputFormat, JsonPathMethod, JsonPathMode, JsonPathNode, JsonPathNodeId,
    JsonPathPolicy, JsonPathRegexFlags, JsonPathStep, JsonPathSubscript, JsonPathUnary,
};
use novarocks_functions::json_path::{PathAuthorError, PathOperation, PathResolution};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, CompileCheckpoints, CompileControlError, FunctionValueType,
    ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
};
use novarocks_sql_parser::json_path::{self as syntax, Binary, Comparison, Method, Step, Unary};
use novarocks_sql_parser::{Span, ast};

use invocation::{prepare_invocation, prepare_result};

pub(super) use invocation::{
    NestedPath, NestedPaths, ScalarPath, canonical_name, validate_path_name,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PathDiagnosticKind {
    Syntax,
    InvalidPath,
    DuplicateParameterName,
    TypeMismatch,
    InvalidFunctionArgument,
    UnsupportedParameter,
    InvalidLiteral,
}

#[derive(Debug)]
pub(super) struct PathDiagnostic {
    pub kind: PathDiagnosticKind,
    pub span: Span,
    pub path_span: Option<Span>,
    pub message: String,
}

#[derive(Debug)]
pub(super) enum PathAnalysisError {
    Diagnostic(PathDiagnostic),
    Control(CompileControlError),
    Host(novarocks_functions::KernelFailure),
    LiteralTyping(TypingError, Span),
    Contract(JsonPathContractError),
}

impl From<CompileControlError> for PathAnalysisError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

impl From<JsonPathContractError> for PathAnalysisError {
    fn from(error: JsonPathContractError) -> Self {
        match error {
            JsonPathContractError::Control(error) => Self::Control(error),
            error => Self::Contract(error),
        }
    }
}

#[derive(Debug)]
pub(super) struct AnalyzedJsonPath {
    pub request: JsonPathCall,
    /// Original PASSING inputs requiring an ordinary SQL conversion to text.
    pub passing_coercions: Box<[Option<FunctionValueType>]>,
    /// Bounded QUERY output is converted after serialization and ON ERROR.
    pub output_coercion: Option<FunctionValueType>,
}

type AuthorRecipe<'a> = dyn FnMut(
        PathOperation<'_>,
        &[Option<&FunctionValueType>],
        Option<&FunctionValueType>,
        &mut CompileCheckpoints<'_>,
    ) -> Result<PathResolution, PathAuthorError>
    + 'a;

type ValidateRegex<'a> = dyn FnMut(&str, JsonPathRegexFlags, &mut CompileCheckpoints<'_>) -> Result<(), PathAuthorError>
    + 'a;

pub(super) struct PathAuthors<'a> {
    pub recipe: &'a mut AuthorRecipe<'a>,
    pub regex: &'a mut ValidateRegex<'a>,
}

#[recursive::recursive]
pub(super) fn analyze_json_path(
    invocation: &ast::JsonPathInvocation,
    scalar: ScalarPath<'_>,
    scalar_span: Span,
    typed_inputs: &[FunctionValueType],
    typing: &TypingContext<'_>,
    storage: ValueTypeStorageLifetime,
    authors: PathAuthors<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<AnalyzedJsonPath, PathAnalysisError> {
    let invocation_facts = prepare_invocation(invocation, scalar, scalar_span, typed_inputs, work)?;
    let literal = &invocation.json_path;
    let syntax =
        syntax::parse_observed(&literal.value, || work.step()).map_err(|error| match error {
            syntax::ParseFailure::Control(error) => PathAnalysisError::Control(error),
            syntax::ParseFailure::Syntax(cause) => diagnostic(
                PathDiagnosticKind::Syntax,
                syntax_location(literal, cause.span),
                Some(cause.span),
                cause.to_string(),
            ),
        })?;
    let mode = match syntax.mode() {
        syntax::PathMode::Lax => JsonPathMode::Lax,
        syntax::PathMode::Strict => JsonPathMode::Strict,
    };

    let mut analyzer = PathAnalyzer {
        literal,
        parameters: &invocation_facts.parameters,
        inputs: &invocation_facts.inputs,
        typing,
        authors,
        types: Vec::new(),
    };
    let mut nodes = Vec::new();
    for node in syntax.nodes() {
        work.step()?;
        let (step, value_type) = analyzer.analyze(node, work)?;
        nodes.push(JsonPathNode {
            subtree_start: ordinal(node.subtree_start)?.get(),
            step,
        });
        analyzer.types.push(value_type);
    }

    let mut result = prepare_result(scalar, scalar_span, &invocation_facts.inputs[0].value_type)?;
    if let ScalarPath::Value {
        on_empty, on_error, ..
    } = scalar
    {
        let root_type = analyzer.types.last().and_then(Option::as_ref);
        work.flush()?;
        let conversion = (analyzer.authors.recipe)(
            PathOperation::ValueConversion,
            &[root_type],
            Some(&result.value_type),
            work,
        )
        .map_err(|error| author_error(error, PathDiagnosticKind::TypeMismatch, scalar_span, None))?
        .dispatch;
        result.policy = Some(JsonPathPolicy::Value {
            on_empty: invocation::value_behavior(on_empty),
            on_error: invocation::value_behavior(on_error),
            conversion,
        });
    }
    let mut children = Vec::new();
    if let ScalarPath::Items {
        on_error,
        nested: Some(nested),
    } = scalar
    {
        // A nested path reads one item of its parent and no PASSING values.
        let item = [invocation::path_item_type(scalar_span)?];
        for nested in &nested.paths {
            work.step()?;
            let child = analyze_json_path(
                &nested.invocation,
                ScalarPath::Items {
                    on_error,
                    nested: nested.nested.as_ref(),
                },
                nested.invocation.json_path.span,
                &item,
                typing,
                storage.clone(),
                PathAuthors {
                    recipe: &mut *analyzer.authors.recipe,
                    regex: &mut *analyzer.authors.regex,
                },
                work,
            )?;
            children.push(child.request);
        }
        let policy = invocation::items_policy(on_error, Some(nested.nesting.clone()));
        result.value_type = invocation::path_rows_type(&policy, &children, scalar_span)?;
        result.policy = Some(policy);
    }
    let parts = JsonPathCallParts {
        mode,
        inputs: invocation_facts.inputs,
        nodes: nodes.into_boxed_slice(),
        result_type: result.value_type,
        policy: result.policy.expect("all scalar path policies specified"),
        children: children.into_boxed_slice(),
    };
    let request = JsonPathCall::try_new(parts, storage, work)?;
    Ok(AnalyzedJsonPath {
        request,
        passing_coercions: invocation_facts.passing_coercions,
        output_coercion: result.output_coercion,
    })
}

fn syntax_location(literal: &ast::JsonPathString, relative: Span) -> Span {
    if literal.span.is_empty() {
        return literal.span;
    }
    // Like Trino, the path parser reports its decoded position relative to
    // the opening SQL string delimiter. Keep the original decoded range too.
    let start = (literal.span.start() + 1 + relative.start()).min(literal.span.end() - 1);
    let end = (literal.span.start() + 1 + relative.end())
        .max(start + 1)
        .min(literal.span.end());
    Span::new(start, end)
}

fn diagnostic(
    kind: PathDiagnosticKind,
    span: Span,
    path_span: Option<Span>,
    message: impl Into<String>,
) -> PathAnalysisError {
    PathAnalysisError::Diagnostic(PathDiagnostic {
        kind,
        span,
        path_span,
        message: message.into(),
    })
}

fn author_error(
    error: PathAuthorError,
    kind: PathDiagnosticKind,
    span: Span,
    decoded: Option<Span>,
) -> PathAnalysisError {
    match error {
        PathAuthorError::Control(error) => PathAnalysisError::Control(error),
        PathAuthorError::Host(error) => PathAnalysisError::Host(error),
        PathAuthorError::Invalid(message) => diagnostic(kind, span, decoded, message),
    }
}

fn ordinal(ordinal: usize) -> Result<JsonPathNodeId, PathAnalysisError> {
    u32::try_from(ordinal)
        .map(JsonPathNodeId::new)
        .map_err(|_| JsonPathContractError::NodeReference.into())
}

struct PathAnalyzer<'a, 'b> {
    literal: &'a ast::JsonPathString,
    parameters: &'a HashMap<String, u32>,
    inputs: &'a [JsonPathInput],
    typing: &'a TypingContext<'a>,
    authors: PathAuthors<'b>,
    types: Vec<Option<FunctionValueType>>,
}

impl PathAnalyzer<'_, '_> {
    fn analyze(
        &mut self,
        node: &syntax::PathNode,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(JsonPathStep, Option<FunctionValueType>), PathAnalysisError> {
        let span = node.span;
        let step = match &node.step {
            Step::Context => JsonPathStep::Context,
            Step::Current => JsonPathStep::Current,
            Step::Last => {
                return Ok((
                    JsonPathStep::Last,
                    Some(FunctionValueType::new(DataType::Int32, false)),
                ));
            }
            Step::Parameter(name) => {
                let slot = self.slot(*name, work)?;
                let input = &self.inputs[slot as usize];
                let known = (input.format == JsonPathInputFormat::SqlValue
                    && input.value_type.data_type() != &DataType::Null)
                    .then(|| input.value_type.clone());
                return Ok((JsonPathStep::Parameter(slot), known));
            }
            Step::Null => JsonPathStep::Null,
            Step::Boolean(_) | Step::Number { .. } | Step::String(_) => {
                let value = literal::analyze(self.literal, node, self.typing, work)?;
                let value_type = value.value_type().clone();
                return Ok((
                    JsonPathStep::Literal {
                        value,
                        value_type: value_type.clone(),
                    },
                    Some(value_type),
                ));
            }
            Step::Member { base, name } => JsonPathStep::Member {
                base: ordinal(*base)?,
                key: name.map(|name| self.member(name, work)).transpose()?,
            },
            Step::Descendant { base, name } => JsonPathStep::Descendant {
                base: ordinal(*base)?,
                key: self.member(*name, work)?,
            },
            Step::Array { base, subscripts } => {
                let mut bound = Vec::new();
                for subscript in subscripts {
                    work.step()?;
                    bound.push(JsonPathSubscript {
                        start: ordinal(subscript.start)?,
                        end: subscript.end.map(ordinal).transpose()?,
                    });
                }
                JsonPathStep::Array {
                    base: ordinal(*base)?,
                    subscripts: bound.into_boxed_slice(),
                }
            }
            Step::Filter { base, predicate } => {
                let step = JsonPathStep::Filter {
                    base: ordinal(*base)?,
                    predicate: ordinal(*predicate)?,
                };
                return Ok((step, self.types[*base].clone()));
            }
            Step::Unary { operand, operation } => {
                let op = match operation {
                    Unary::Plus => JsonPathUnary::Plus,
                    Unary::Minus => JsonPathUnary::Minus,
                };
                let resolution = self.resolve(PathOperation::Unary(op), &[*operand], span, work)?;
                let step = JsonPathStep::Unary {
                    operand: ordinal(*operand)?,
                    op,
                    dispatch: resolution.dispatch,
                };
                return Ok((step, resolution.value_type));
            }
            Step::Binary {
                left,
                right,
                operation,
            } => {
                let op = match operation {
                    Binary::Add => JsonPathBinary::Add,
                    Binary::Subtract => JsonPathBinary::Subtract,
                    Binary::Multiply => JsonPathBinary::Multiply,
                    Binary::Divide => JsonPathBinary::Divide,
                    Binary::Remainder => JsonPathBinary::Remainder,
                };
                let resolution =
                    self.resolve(PathOperation::Binary(op), &[*left, *right], span, work)?;
                let step = JsonPathStep::Binary {
                    left: ordinal(*left)?,
                    right: ordinal(*right)?,
                    op,
                    dispatch: resolution.dispatch,
                };
                return Ok((step, resolution.value_type));
            }
            Step::Method { base, method } => {
                let (method, result) = self.method(*base, *method, span, work)?;
                return Ok((
                    JsonPathStep::Method {
                        base: ordinal(*base)?,
                        method,
                    },
                    result,
                ));
            }
            Step::Comparison {
                left,
                right,
                operation,
            } => {
                let op = match operation {
                    Comparison::Equal => JsonPathComparison::Equal,
                    Comparison::NotEqual => JsonPathComparison::NotEqual,
                    Comparison::Less => JsonPathComparison::Less,
                    Comparison::LessEqual => JsonPathComparison::LessEqual,
                    Comparison::Greater => JsonPathComparison::Greater,
                    Comparison::GreaterEqual => JsonPathComparison::GreaterEqual,
                };
                let resolution =
                    self.resolve(PathOperation::Compare(op), &[*left, *right], span, work)?;
                JsonPathStep::Comparison {
                    left: ordinal(*left)?,
                    right: ordinal(*right)?,
                    op,
                    dispatch: resolution.dispatch,
                }
            }
            Step::And(left, right) => JsonPathStep::And(ordinal(*left)?, ordinal(*right)?),
            Step::Or(left, right) => JsonPathStep::Or(ordinal(*left)?, ordinal(*right)?),
            Step::Exists(path) => JsonPathStep::Exists(ordinal(*path)?),
            Step::Not(predicate) => JsonPathStep::Not(ordinal(*predicate)?),
            Step::IsUnknown(predicate) => JsonPathStep::IsUnknown(ordinal(*predicate)?),
            Step::StartsWith { value, prefix } => JsonPathStep::StartsWith {
                value: ordinal(*value)?,
                prefix: ordinal(*prefix)?,
            },
            Step::LikeRegex {
                value,
                pattern,
                flags,
            } => {
                let pattern_text = literal::decode_string(&self.literal.value, *pattern, work)?;
                let flags = self.regex_flags(*flags, work)?;
                work.flush()?;
                (self.authors.regex)(&pattern_text, flags, work).map_err(|error| {
                    author_error(
                        error,
                        PathDiagnosticKind::InvalidPath,
                        self.literal.span,
                        Some(*pattern),
                    )
                })?;
                JsonPathStep::LikeRegex {
                    value: ordinal(*value)?,
                    pattern: pattern_text.into_owned().into_boxed_str(),
                    flags,
                }
            }
        };
        let value_type = step
            .is_predicate()
            .then(|| FunctionValueType::new(DataType::Boolean, false));
        Ok((step, value_type))
    }

    fn resolve(
        &mut self,
        operation: PathOperation<'_>,
        children: &[usize],
        span: Span,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<PathResolution, PathAnalysisError> {
        let mut operands = [None; 2];
        for (operand, child) in operands.iter_mut().zip(children) {
            *operand = self.types[*child].as_ref();
        }
        work.flush()?;
        (self.authors.recipe)(operation, &operands[..children.len()], None, work).map_err(|error| {
            author_error(
                error,
                PathDiagnosticKind::InvalidPath,
                self.literal.span,
                Some(span),
            )
        })
    }

    fn method(
        &mut self,
        base: usize,
        method: Method,
        span: Span,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(JsonPathMethod, Option<FunctionValueType>), PathAnalysisError> {
        let template = if let Method::Datetime(Some(token)) = method {
            Some(literal::decode_string(&self.literal.value, token, work)?)
        } else {
            None
        };
        let operation = match method {
            Method::Type => return Ok((JsonPathMethod::Type, Some(type_method_result()))),
            Method::Size => {
                return Ok((
                    JsonPathMethod::Size,
                    Some(FunctionValueType::new(DataType::Int32, false)),
                ));
            }
            Method::KeyValue => return Ok((JsonPathMethod::KeyValue, None)),
            Method::Double => PathOperation::Double,
            Method::Ceiling => PathOperation::Ceiling,
            Method::Floor => PathOperation::Floor,
            Method::Abs => PathOperation::Abs,
            Method::Datetime(_) => PathOperation::Datetime(template.as_deref()),
        };
        let resolution = self.resolve(operation, &[base], span, work)?;
        let method = match method {
            Method::Double => JsonPathMethod::Double(resolution.dispatch),
            Method::Ceiling => JsonPathMethod::Ceiling(resolution.dispatch),
            Method::Floor => JsonPathMethod::Floor(resolution.dispatch),
            Method::Abs => JsonPathMethod::Abs(resolution.dispatch),
            Method::Datetime(_) => JsonPathMethod::Datetime {
                template: template.map(|text| text.into_owned().into_boxed_str()),
                dispatch: resolution.dispatch,
            },
            Method::Type | Method::Size | Method::KeyValue => unreachable!("dispatch-free methods"),
        };
        Ok((method, resolution.value_type))
    }

    fn slot(
        &self,
        span: Span,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<u32, PathAnalysisError> {
        let name = &self.literal.value[span.start()..span.end()];
        if let Some(slot) = self.parameters.get(name) {
            return Ok(*slot);
        }
        let mut similar = false;
        for parameter in self.parameters.keys() {
            work.step()?;
            if parameter.eq_ignore_ascii_case(name) {
                similar = true;
                break;
            }
        }
        let mut message = format!("no value passed for parameter {name}");
        if similar {
            message.push_str(&format!(
                ". Try quoting \"{name}\" in the PASSING clause to match case"
            ));
        }
        Err(diagnostic(
            PathDiagnosticKind::InvalidPath,
            self.literal.span,
            Some(span),
            message,
        ))
    }

    fn member(
        &self,
        name: syntax::MemberName,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Box<str>, PathAnalysisError> {
        if name.quoted {
            return Ok(
                literal::decode_string(&self.literal.value, name.span, work)?
                    .into_owned()
                    .into_boxed_str(),
            );
        }
        Ok(self.literal.value[name.span.start()..name.span.end()].into())
    }

    fn regex_flags(
        &self,
        flags: Option<Span>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<JsonPathRegexFlags, PathAnalysisError> {
        let mut parsed = JsonPathRegexFlags::default();
        if let Some(span) = flags {
            for flag in literal::decode_string(&self.literal.value, span, work)?.chars() {
                work.step()?;
                let slot = match flag {
                    'i' => &mut parsed.case_insensitive,
                    'm' => &mut parsed.multi_line,
                    's' => &mut parsed.dot_all,
                    'x' => &mut parsed.extended,
                    _ => {
                        return Err(diagnostic(
                            PathDiagnosticKind::InvalidPath,
                            self.literal.span,
                            Some(span),
                            format!("invalid like_regex flag in JSON path: {flag}"),
                        ));
                    }
                };
                if *slot {
                    return Err(diagnostic(
                        PathDiagnosticKind::InvalidPath,
                        self.literal.span,
                        Some(span),
                        format!("duplicate like_regex flag in JSON path: {flag}"),
                    ));
                }
                *slot = true;
            }
        }
        Ok(parsed)
    }
}

fn type_method_result() -> FunctionValueType {
    // Trino's type() labels fit in VARCHAR(27), including the time zone names.
    let storage = ValueTypeStorageLifetime::pure();
    let character = CharacterType::new(CharacterKind::Varchar, 27).expect("valid type() width");
    let ty = ValueTypeRef::try_new(
        ValueKind::BoundedCharacter(character),
        false,
        storage.clone(),
    )
    .expect("valid type() result");
    let layout = ValueLayout::try_from_normalized_arrow(DataType::Utf8View, storage)
        .expect("valid text layout");
    FunctionValueType::try_from_value(ty, layout).expect("valid type() binding")
}
