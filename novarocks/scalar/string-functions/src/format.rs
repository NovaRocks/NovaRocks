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
        work.with_buffer(|tokens| {
            spec::parse(template, work, |token| Ok(tokens.push(token)?))?;
            for measuring in [true, false] {
                let mut output = Output {
                    writer: out,
                    measuring,
                    work,
                };
                render(template, tokens.as_slice(), &values, *locale, &mut output)?;
                if measuring {
                    out.finish_preflight()?
                }
            }
            Ok(RowResult::Value(()))
        })
    }
}

mod number;
mod output;
mod spec;

use arrow_schema::DataType;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, OuterFailureProjection,
};
use novarocks_functions::authoring::row::{
    BigInt, Boolean, Decimal128, Double, Integer, NestedValue, Real, RowView, SmallInt,
    TextPreflight, TinyInt,
};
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
    args: &RowView<'_, '_>,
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
        convert(spec, args.field(index)?, locale, out)?;
    }
    out.push(&template[end..])
}

fn convert(
    spec: Spec,
    value: NestedValue<'_, '_>,
    locale: TemporalLocale,
    out: &mut Output<'_, '_, '_>,
) -> Result<(), RowFailure> {
    let kind = spec.kind.to_ascii_lowercase();
    let ty = value.binding().data_type();
    let wrong = || {
        error(
            out.work,
            spec.start,
            "Conversion does not match argument type",
        )
    };
    if spec.date_suffix.is_some() || matches!(kind, b'c' | b'h') {
        // All integral operands become Long, which Java rejects for %c.
        if !value.is_null()
            && (kind == b'c'
                || (kind == b't'
                    && !matches!(
                        ty,
                        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                    )))
        {
            return Err(wrong());
        }
        return Err(unsupported(
            "Date, character and hash format conversions are not supported",
        ));
    }
    if kind == b'b' {
        let truth = if matches!(ty, DataType::Boolean) {
            value.read::<Boolean>()?.unwrap_or(false)
        } else {
            !value.is_null()
        };
        return out.text(spec, if truth { "true" } else { "false" });
    }
    if value.is_null() {
        return out.text(spec, "null");
    }
    let missing = || invalid("Non-null format argument has no value");
    let number = match ty {
        DataType::Boolean if kind == b's' => {
            return out.text(
                spec,
                if value.read::<Boolean>()?.ok_or_else(missing)? {
                    "true"
                } else {
                    "false"
                },
            );
        }
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 if kind == b's' => {
            return out.text(spec, value.read::<Text>()?.ok_or_else(missing)?.as_str()?);
        }
        DataType::Int8 => Number::Integer(value.read::<TinyInt>()?.ok_or_else(missing)?.into()),
        DataType::Int16 => Number::Integer(value.read::<SmallInt>()?.ok_or_else(missing)?.into()),
        DataType::Int32 => Number::Integer(value.read::<Integer>()?.ok_or_else(missing)?.into()),
        DataType::Int64 => Number::Integer(value.read::<BigInt>()?.ok_or_else(missing)?),
        DataType::Float32 => Number::Real(value.read::<Real>()?.ok_or_else(missing)?),
        DataType::Float64 => Number::Double(value.read::<Double>()?.ok_or_else(missing)?),
        DataType::Decimal128(_, scale) => {
            Number::Decimal(value.read::<Decimal128>()?.ok_or_else(missing)?, *scale)
        }
        _ => return Err(wrong()),
    };
    if kind == b's' {
        out.text(spec, &number.plain())
    } else {
        number.render(spec, locale, out)
    }
}
