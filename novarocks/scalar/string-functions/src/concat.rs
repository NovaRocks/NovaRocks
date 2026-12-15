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

use super::{MayRaise, Profile, Public, fixed, invalid_argument};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, KernelDiagnostic,
    KernelFailure, ScalarCallContract,
    authoring::{
        CharacterKind, CharacterWidth, FunctionNullBehavior, PureCompileControl, TypeSpec,
        row::{
            ByteWriter, Bytes, RowFailure, RowFunction, RowResult, RowWork, Text, TextPreflight,
            TextValue, TextWriter, Variadic, VariadicBytes, VariadicText,
        },
    },
    builtin::string_concat_core::{
        ConcatLength, concat_length_observed, concat_ws_length_observed, emit_concat_observed,
        emit_concat_ws_observed,
    },
    character_value::{fixed_char_padding, fixed_char_width},
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let concat = Profile::new("concat", "string-concat-profile-v1")?;
    let mut text = concat.row(
        vec![TypeSpec::Utf8; 3],
        TypeSpec::Utf8,
        MayRaise,
        TextConcat,
    );
    text.signature.variadic = true;
    let mut binary = concat.row(
        vec![TypeSpec::Binary; 3],
        TypeSpec::Binary,
        MayRaise,
        ByteConcat,
    );
    binary.signature.variadic = true;
    let char_pair = concat.row(
        vec![
            fixed(),
            TypeSpec::Character(CharacterKind::Char, CharacterWidth::Argument("y")),
        ],
        TypeSpec::Character(CharacterKind::Char, CharacterWidth::Sum("x", "y")),
        MayRaise,
        CharConcat,
    );
    concat.install(builder, Public, vec![text, binary, char_pair])?;
    let ws = Profile::new("concat_ws", "string-concat-ws-profile-v1")?;
    let mut separated = ws.row(vec![TypeSpec::Utf8; 3], TypeSpec::Utf8, MayRaise, Separated);
    separated.signature.variadic = true;
    separated.effects.null_behavior = FunctionNullBehavior::StrictPositions(Box::new([0]));
    ws.install(builder, Public, vec![separated])
}

fn missing() -> KernelFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(
        "concatenation lost a selected argument",
    ))
}
fn measured(length: ConcatLength) -> Result<RowResult<usize>, RowFailure> {
    match length {
        ConcatLength::Null => Ok(RowResult::Null),
        ConcatLength::TooLong => Err(invalid_argument("Concatenated string is too large")),
        ConcatLength::Value(bytes) => Ok(RowResult::Value(bytes)),
    }
}

struct TextConcat;
impl TextConcat {
    fn length(values: &VariadicText<'_, '_>) -> Result<RowResult<usize>, RowFailure> {
        let mut iter = values.iter();
        measured(concat_length_observed::<str, _, KernelFailure>(
            values.len(),
            &mut iter,
            |iter, _| {
                iter.next()
                    .ok_or_else(missing)??
                    .map(|v| v.as_str())
                    .transpose()
            },
        )?)
    }
}

impl RowFunction for TextConcat {
    type Inputs = Variadic<Text>;
    type Output = Text;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        values: VariadicText<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        Self::length(&values)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        values: VariadicText<'row, 'control>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        if out.is_view() {
            let RowResult::Value(len) = Self::length(&values)? else {
                return Ok(RowResult::Null);
            };
            out.check_lower_bound(len)?;
        }
        let mut iter = values.iter();
        emit_concat_observed(
            values.len(),
            &mut iter,
            |iter, _| {
                iter.next()
                    .ok_or_else(missing)??
                    .ok_or_else(missing)?
                    .as_str()
            },
            |_, part| out.append(part),
            |_, _| work.charge(1),
        )?;
        Ok(RowResult::Value(()))
    }
}

struct ByteConcat;
impl ByteConcat {
    fn length(values: &VariadicBytes<'_, '_>) -> Result<RowResult<usize>, RowFailure> {
        let mut iter = values.iter();
        measured(concat_length_observed::<[u8], _, KernelFailure>(
            values.len(),
            &mut iter,
            |iter, _| {
                iter.next()
                    .ok_or_else(missing)??
                    .map(|v| v.as_bytes())
                    .transpose()
            },
        )?)
    }
}

impl RowFunction for ByteConcat {
    type Inputs = Variadic<Bytes>;
    type Output = Bytes;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        values: VariadicBytes<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        Self::length(&values)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        values: VariadicBytes<'row, 'control>,
        out: &mut ByteWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        if out.is_view() {
            let RowResult::Value(len) = Self::length(&values)? else {
                return Ok(RowResult::Null);
            };
            out.check_lower_bound(len)?;
        }
        let mut iter = values.iter();
        emit_concat_observed(
            values.len(),
            &mut iter,
            |iter, _| {
                iter.next()
                    .ok_or_else(missing)??
                    .ok_or_else(missing)?
                    .as_bytes()
            },
            |_, part| out.append(part),
            |_, _| work.charge(1),
        )?;
        Ok(RowResult::Value(()))
    }
}

fn char_padding(
    left: &TextValue<'_, '_, '_>,
    right: &TextValue<'_, '_, '_>,
    width: Option<usize>,
) -> Result<(usize, usize), RowFailure> {
    let length = concat_length_observed::<str, _, KernelFailure>(2, &mut (), |_, index| {
        Ok(Some(if index == 0 {
            left.as_str()?
        } else {
            right.as_str()?
        }))
    })?;
    let RowResult::Value(length) = measured(length)? else {
        return Err(missing().into());
    };
    let width = width.ok_or_else(missing)?;
    let padding = if right.byte_len() == 0 {
        0
    } else {
        let count = left.chars().try_fold(0usize, |n, ch| ch.map(|_| n + 1))?;
        fixed_char_padding(width, count)?
    };
    Ok((length + padding, padding))
}

struct CharConcat;
impl RowFunction for CharConcat {
    type Inputs = (Text, Text);
    type Output = Text;
    type State = Option<usize>;
    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(contract
            .value_argument_types()
            .next()
            .and_then(fixed_char_width))
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        (left, right): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(left), Some(right)) = (left, right) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(char_padding(&left, &right, *width)?.0))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        (left, right): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(left), Some(right)) = (left, right) else {
            return Ok(RowResult::Null);
        };
        let (length, padding) = char_padding(&left, &right, *width)?;
        out.check_lower_bound(length)?;
        out.append(left.as_str()?)?;
        for _ in 0..padding {
            out.append(" ")?;
        }
        out.append(right.as_str()?)?;
        Ok(RowResult::Value(()))
    }
}

struct Separated;
impl Separated {
    fn length(
        separator: &str,
        values: &VariadicText<'_, '_>,
        work: &RowWork<'_>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let mut iter = values.iter();
        let length = concat_ws_length_observed(
            values.len() + 1,
            &mut iter,
            |iter, index| {
                if index == 0 {
                    Ok(Some(separator))
                } else {
                    iter.next()
                        .ok_or_else(missing)??
                        .map(|v| v.as_str())
                        .transpose()
                }
            },
            |_, _| work.charge(1),
            |_, _| work.charge(1),
        )?;
        measured(length)
    }
}
impl RowFunction for Separated {
    type Inputs = (Text, Variadic<Text>);
    type Output = Text;
    type State = ();
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (separator, values): (
            Option<TextValue<'batch, 'row, 'control>>,
            VariadicText<'row, 'control>,
        ),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let Some(separator) = separator else {
            return Ok(RowResult::Null);
        };
        Self::length(separator.as_str()?, &values, work)
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (separator, values): (
            Option<TextValue<'batch, 'row, 'control>>,
            VariadicText<'row, 'control>,
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(separator) = separator else {
            return Ok(RowResult::Null);
        };
        let separator = separator.as_str()?;
        if out.is_view() {
            let RowResult::Value(len) = Self::length(separator, &values, work)? else {
                return Ok(RowResult::Null);
            };
            out.check_lower_bound(len)?;
        }
        let mut iter = values.iter();
        emit_concat_ws_observed(
            values.len() + 1,
            &mut iter,
            |_| Ok(separator),
            |iter, _| {
                iter.next()
                    .ok_or_else(missing)??
                    .map(|v| v.as_str())
                    .transpose()
            },
            |_, part| out.append(part),
            |_, _| work.charge(1),
        )?;
        Ok(RowResult::Value(()))
    }
}
