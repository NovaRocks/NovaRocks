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

//! Joda-style date/time patterns, distinct from the percent-based calendar functions.

mod format;
mod parse;
mod labels {
    include!("../temporal-labels/labels.rs");
}

use super::{overload, strict_result, varchar};
use crate::calendar::date_pattern::{CalendarMillis, Field};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, FunctionVisibility,
    KernelDiagnostic, KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        PureCompileControl, ScalarFunctionFacts, ScalarPartialDefinition, Signature, TypeSpec,
        row::{
            BorrowedText, FailureClass, FailureFact, FailureProjection, RowFailure, RowFunction,
            RowInputs, RowKernelFactory, RowOutput, RowResult, RowWork, Temporal, Text,
            TextPreflight, kernel_reason,
        },
    },
    temporal_cast::Facts,
};
use novarocks_scalar_types::{
    SemanticParameterKey as Key, TemporalLocale, TemporalPrecision, TemporalType, TemporalValue,
    TimeZoneKey,
};

// Design: ADR-0356 (docs/adr/ADR-0356-freeze-temporal-template-language-and-year-window.md)
pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let register = |builder: &mut EngineFunctionCatalogBuilder,
                    name: &'static str,
                    description,
                    signatures: Vec<(Signature, RowKernelFactory)>,
                    keys: &[Key]| {
        let id = PureImplementationId::try_new(format!("builtin.scalar/{name}/pattern-v1"))?;
        builder.register_partial_scalar(
            "temporal-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name,
                    visibility: FunctionVisibility::Public,
                    description,
                },
                overloads: signatures
                    .into_iter()
                    .map(|(signature, body)| {
                        overload(signature, &id, body, keys, Some(strict_result))
                    })
                    .collect(),
            },
        )
    };
    register(
        builder,
        "parse_datetime",
        "Parses the specified date/time by the given format",
        vec![(
            Signature::new(
                vec![varchar("x"), varchar("y")],
                TypeSpec::FixedTemporal(TemporalType::TimestampWithTimeZone(
                    TemporalPrecision::DEFAULT,
                )),
            ),
            RowKernelFactory::new(Parse),
        )],
        &[Key::StatementStartUtc, Key::TimeZone, Key::Locale],
    )?;
    register(
        builder,
        "format_datetime",
        "Formats the given time by the given format",
        [
            TypeSpec::Timestamp("p"),
            TypeSpec::TimestampWithTimeZone("p"),
        ]
        .into_iter()
        .map(|ty| {
            (
                Signature::new(vec![ty, varchar("x")], TypeSpec::Utf8)
                    .with_explicit_result_layout(),
                RowKernelFactory::new(Format),
            )
        })
        .collect(),
        &[Key::Locale],
    )
}

struct Format;
struct Parse;

fn invalid(message: &'static str) -> KernelFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(message))
}

fn language(facts: &Facts) -> Result<usize, RowFailure> {
    match facts
        .locale
        .ok_or_else(|| invalid("Missing pattern language"))?
    {
        TemporalLocale::English => Ok(0),
        TemporalLocale::Chinese => Ok(1),
        TemporalLocale::French => Ok(2),
        TemporalLocale::Unsupported => Err(RowFailure::data(Error::Language)),
    }
}

impl RowFunction for Format {
    type Inputs = (Temporal, BorrowedText);
    type Output = Text;
    type State = Facts;
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Row;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Facts, KernelFailure> {
        Facts::from_contract(contract)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        facts: &Facts,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(pattern)) = inputs else {
            return Ok(RowResult::Null);
        };
        format::print(value, pattern, language(facts)?, writer, work)?;
        Ok(RowResult::Value(()))
    }
}

impl RowFunction for Parse {
    type Inputs = (BorrowedText, BorrowedText);
    type Output = Temporal;
    type State = parse::Context;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        parse::Context::new(Facts::from_contract(contract)?)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<TemporalValue>, RowFailure> {
        let (Some(text), Some(pattern)) = inputs else {
            return Ok(RowResult::Null);
        };
        state.parse(text, pattern, work).map(RowResult::Value)
    }
}

#[derive(Debug)]
enum Error {
    Pattern,
    Language,
    Zone,
    NoParser,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Pattern => "Invalid date pattern or input",
            Self::Language => "Language is not supported for date/time patterns",
            Self::Zone => "Time zone not supported",
            Self::NoParser => "Parsing not supported",
        })
    }
}

impl std::error::Error for Error {}

impl FailureProjection for Error {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Data,
            match self {
                Self::Pattern => kernel_reason::INVALID_FUNCTION_ARGUMENT,
                Self::Language | Self::Zone => kernel_reason::UNSUPPORTED_TEMPORAL,
                Self::NoParser => kernel_reason::TEMPORAL_INTERNAL,
            },
        )
    }
}

fn bad_input() -> RowFailure {
    RowFailure::data(Error::Pattern)
}

#[derive(Clone, Copy)]
enum Token {
    Literal(char),
    Symbol(char, usize, bool),
}

// Only an immediately following numeric token constrains the preceding year.
fn starts_numeric(rest: &str) -> bool {
    match rest.as_bytes().first() {
        Some(b'M') => !rest.starts_with("MMM"),
        Some(c) => b"CDHKSYdehkmswxy".contains(c),
        None => false,
    }
}

fn tokens(
    pattern: &str,
    work: &RowWork<'_>,
    mut emit: impl FnMut(Token) -> Result<(), RowFailure>,
) -> Result<(), RowFailure> {
    if pattern.is_empty() {
        return Err(bad_input());
    }
    let mut quoted = false;
    let mut rest = pattern;
    while let Some(c) = rest.chars().next() {
        work.charge(1)?;
        rest = &rest[c.len_utf8()..];
        if c == '\'' {
            if let Some(suffix) = rest.strip_prefix('\'') {
                rest = suffix;
                emit(Token::Literal(c))?;
            } else {
                quoted = !quoted;
            }
        } else if quoted || !c.is_ascii_alphabetic() {
            emit(Token::Literal(c))?;
        } else {
            if !"CGYxyMdaHhKkmsSeEDwzZ".contains(c) {
                return Err(bad_input());
            }
            let mut width = 1;
            while let Some(suffix) = rest.strip_prefix(c) {
                work.charge(1)?;
                width += 1;
                rest = suffix;
            }
            emit(Token::Symbol(c, width, starts_numeric(rest)))?;
        }
    }
    Ok(())
}

fn canonical(zone: TimeZoneKey) -> &'static str {
    let name = zone.name();
    match labels::IDS.binary_search_by_key(&name, |(alias, _)| *alias) {
        Ok(index) => labels::IDS[index].1,
        Err(_) => name, // Numeric offsets do not appear in the region ID table.
    }
}
