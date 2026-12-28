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

//! SQL FORMAT binds the template separately from an anonymous, heterogeneous row.
use super::*;
use novarocks_functions::{
    FunctionBindingRequest, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{Row, RowInputs, RowResult, RowWork, Text, TextWriter},
    },
    kernel_control::invalid,
    temporal_cast::Facts,
};
use novarocks_scalar_types::{SemanticParameterKey, TemporalLocale};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let profile = Profile::new("__format")?;
    let mut overload = profile.row(
        vec![TypeSpec::Utf8, TypeSpec::AnyType],
        TypeSpec::Utf8,
        MayRaise,
        Format,
    );
    overload.effects.environment_dependencies = Box::new([SemanticParameterKey::Locale]);
    profile.install(builder, Hidden, vec![total(overload)])
}

struct Format;

impl RowFunction for Format {
    type Inputs = (Text, Row);
    type Output = Text;
    type State = TemporalLocale;
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Row;
    const REQUIRES_SCRATCH_HOST: bool = true;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Facts::from_contract(contract)?
            .locale
            .ok_or_else(|| invalid("Missing format locale"))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        locale: &Self::State,
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(template), Some(values)) = inputs else {
            return Ok(RowResult::Null);
        };
        if *locale == TemporalLocale::Unsupported {
            return Err(unsupported("Unsupported format locale"));
        }
        let template = template.as_str()?;
        work.with_buffer(|args| {
            for i in 0..values.len() {
                args.push(Argument::read(values.field(i)?, work)?)?;
            }
            work.with_buffer(|tokens| {
                spec::parse(template, work, |token| Ok(tokens.push(token)?))?;
                for measuring in [true, false] {
                    let mut output = Output {
                        writer: out,
                        measuring,
                        work,
                    };
                    render(
                        template,
                        tokens.as_slice(),
                        args.as_slice(),
                        *locale,
                        &mut output,
                    )?;
                    if measuring {
                        out.finish_preflight()?
                    }
                }
                Ok(RowResult::Value(()))
            })
        })
    }
}

mod argument;
mod calendar;
mod number;
use argument::Argument;
use calendar::Calendar;
mod output;
mod spec;

use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, OuterFailureProjection,
};
use novarocks_functions::authoring::row::TextPreflight;
use number::Number;
use output::Output;
use spec::{Index, Spec};

fn error(work: &RowWork<'_>, at: usize, message: &str) -> RowFailure {
    work.diagnostic(
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        format_args!("Invalid format string at byte {}: {message}", at + 1),
    )
}

#[derive(Debug)]
struct Unsupported(&'static str);
impl std::fmt::Display for Unsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Unsupported {}
impl OuterFailureProjection for Unsupported {}
impl FailureProjection for Unsupported {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Unsupported,
            novarocks_function_types::kernel_failure::UNSUPPORTED_FORMAT,
        )
    }
}
fn unsupported(message: &'static str) -> RowFailure {
    RowFailure::Call(KernelFailure::from_domain(Unsupported(message)))
}

fn render(
    template: &str,
    tokens: &[Spec],
    args: &[Argument<'_>],
    locale: TemporalLocale,
    out: &mut Output<'_, '_, '_>,
) -> Result<(), RowFailure> {
    let mut next = 0;
    let mut previous = None;
    let mut end = 0;
    for &spec in tokens {
        out.work.charge(1)?;
        out.push(&template[end..spec.start])?;
        end = spec.end;
        let index = match spec.index {
            Index::Ordinary => {
                next += 1;
                next - 1
            }
            Index::Explicit(i) => i,
            Index::Previous => {
                previous.ok_or_else(|| error(out.work, spec.start, "No previous argument"))?
            }
            Index::None => {
                out.text(spec, if spec.kind == b'n' { "\n" } else { "%" })?;
                continue;
            }
        };
        if index >= args.len() {
            return Err(error(out.work, spec.start, "Missing format argument"));
        }
        previous = Some(index);
        convert(spec, args[index], locale, out)?;
    }
    out.push(&template[end..])
}

fn convert(
    spec: Spec,
    value: Argument<'_>,
    locale: TemporalLocale,
    out: &mut Output<'_, '_, '_>,
) -> Result<(), RowFailure> {
    let kind = spec.kind.to_ascii_lowercase();
    let wrong = || {
        error(
            out.work,
            spec.start,
            "Conversion does not match argument type",
        )
    };
    if kind == b'b' {
        let truth = !matches!(value, Argument::Null | Argument::Boolean(false));
        return out.text(spec, if truth { "true" } else { "false" });
    }
    if matches!(value, Argument::Null) {
        return out.text(spec, "null");
    }
    if let Some(field) = spec.date_suffix {
        let calendar = match value {
            Argument::Temporal(calendar) => calendar,
            Argument::Number(Number::Integer(millis)) => Calendar::millis(millis),
            _ => return Err(wrong()),
        };
        let text = calendar.field(field, locale).ok_or_else(wrong)?;
        return out.text(spec, &text);
    }
    match (kind, value) {
        // All integral arguments become Java Long, which %c rejects.
        (b'c', _) => Err(wrong()),
        (b'h', _) => out.text(spec, &format!("{:x}", value.java_hash(out.work)?)),
        (b's', Argument::Boolean(value)) => out.text(spec, if value { "true" } else { "false" }),
        (b's', Argument::Text(text, pad)) => out.character(spec, text, pad),
        (b's', Argument::Temporal(calendar)) => out.text(spec, &calendar.plain()),
        (b's', Argument::Number(number)) => out.text(spec, &number.plain()),
        (_, Argument::Number(number)) => number.render(spec, locale, out),
        _ => Err(wrong()),
    }
}
