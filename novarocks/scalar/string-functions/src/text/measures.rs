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

use super::{MayRaise, NoRowError, Profile, Public, invalid_argument, total, unicode, varchar};
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    KernelFailure, ScalarCallContract,
    authoring::{
        CharacterKind, CharacterWidth, PureCompileControl, TypeSpec,
        row::{
            BigInt, Boolean, RowFailure, RowFunction, RowInputs, RowResult, RowWork, Text,
            TextValue, TextWriter, kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let pair = || vec![varchar("x"), varchar("y")];
    for (name, op) in [("starts_with", Affix::Prefix), ("ends_with", Affix::Suffix)] {
        let profile = Profile::new(name)?;
        profile.install(
            builder,
            Public,
            vec![total(profile.row(
                pair(),
                TypeSpec::Boolean,
                NoRowError,
                op,
            ))],
        )?;
    }
    for (name, op) in [
        ("hamming_distance", Distance::Hamming),
        ("levenshtein_distance", Distance::Levenshtein),
    ] {
        let profile = Profile::new(name)?;
        profile.install(
            builder,
            Public,
            vec![total(profile.row(pair(), TypeSpec::Int64, MayRaise, op))],
        )?;
    }
    let luhn = Profile::new("luhn_check")?;
    luhn.install(
        builder,
        Public,
        vec![total(luhn.row(
            vec![TypeSpec::Utf8],
            TypeSpec::Boolean,
            MayRaise,
            Luhn,
        ))],
    )?;
    let soundex = Profile::new("soundex")?;
    let code = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Fixed(4));
    soundex.install(
        builder,
        Public,
        vec![total(soundex.row(
            vec![TypeSpec::Utf8],
            code,
            MayRaise,
            Soundex,
        ))],
    )
}

enum Affix {
    Prefix,
    Suffix,
}

impl RowFunction for Affix {
    type Inputs = (Text, Text);
    type Output = Boolean;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (source, affix): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        let (Some(source), Some(affix)) = (source, affix) else {
            return Ok(RowResult::Null);
        };
        if source.byte_len() < affix.byte_len() {
            return Ok(RowResult::Value(false));
        }
        let affix = affix.as_str()?;
        work.charge(affix.len())?;
        Ok(RowResult::Value(source.with_opaque(|s| match self {
            Self::Prefix => s.starts_with(affix),
            Self::Suffix => s.ends_with(affix),
        })?))
    }
}

enum Distance {
    Hamming,
    Levenshtein,
}

impl RowFunction for Distance {
    type Inputs = (Text, Text);
    type Output = BigInt;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (left, right): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let (Some(left), Some(right)) = (left, right) else {
            return Ok(RowResult::Null);
        };
        let distance = match self {
            Self::Hamming => {
                let (mut a, mut b) = (left.chars(), right.chars());
                let mut count = 0;
                loop {
                    match (a.next().transpose()?, b.next().transpose()?) {
                        (Some(x), Some(y)) => count += usize::from(x != y),
                        (None, None) => break count,
                        _ => {
                            return Err(invalid_argument(
                                "The input strings to hamming_distance function must have the same length",
                            ));
                        }
                    }
                }
            }
            Self::Levenshtein => levenshtein(left.as_str()?, right.as_str()?, work)?,
        };
        Ok(RowResult::Value(distance as i64))
    }
}

fn levenshtein(left: &str, right: &str, work: &RowWork<'_>) -> Result<usize, RowFailure> {
    let (mut long, mut short) =
        work.opaque(|| ((left, left.chars().count()), (right, right.chars().count())))?;
    if long.1 < short.1 {
        std::mem::swap(&mut long, &mut short);
    }
    let ((long, m), (short, n)) = (long, short);
    if n == 0 {
        return Ok(m);
    }
    // Trino 484 counts the inner loop after the first column.
    if (m as u128) * ((n - 1) as u128) > 1_000_000 {
        return Err(invalid_argument(
            "The combined inputs for Levenshtein distance are too large",
        ));
    }
    let mut chars = short.chars();
    work.with_scratch(
        n,
        |j| (chars.next().expect("counted code point"), j + 1),
        |row| {
            for (i, a) in long.chars().enumerate() {
                let mut diagonal = i;
                let mut previous = i + 1;
                for (b, above) in row.iter_mut() {
                    work.charge(1)?;
                    let next = if a == *b {
                        diagonal
                    } else {
                        1 + previous.min(*above).min(diagonal)
                    };
                    diagonal = *above;
                    *above = next;
                    previous = next;
                }
            }
            Ok(row[n - 1].1)
        },
    )
}

struct Luhn;

impl RowFunction for Luhn {
    type Inputs = Text;
    type Output = Boolean;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<TextValue<'batch, 'row, 'control>>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let mut sum = 0;
        for (i, ch) in input.chars().rev().enumerate() {
            let ch = ch?;
            if !ch.is_ascii_digit() {
                return Err(invalid_argument("Input contains non-digit character"));
            }
            let mut digit = ch as u8 - b'0';
            if i % 2 == 1 {
                digit *= 2;
                if digit > 9 {
                    digit -= 9;
                }
            }
            sum = (sum + digit) % 10;
        }
        Ok(RowResult::Value(input.byte_len() != 0 && sum == 0))
    }
}

struct Soundex;

impl RowFunction for Soundex {
    type Inputs = Text;
    type Output = Text;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        const CODES: &[u8; 26] = b"01230120022455012623010202";
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let mut code = [b'0'; 4];
        let mut len = 0;
        let mut last = b'0';
        'letters: for ch in input.chars() {
            let ch = ch?;
            if !unicode::is_bmp_letter(ch) {
                continue;
            }
            // English uppercase expands some letters (e.g. sharp s) before encoding.
            for letter in ch.to_uppercase() {
                if len != 0 && matches!(letter, 'H' | 'W') {
                    continue;
                }
                let index = letter as i32 - 'A' as i32;
                let Some(&digit) = CODES.get(index as usize) else {
                    return Err(work.diagnostic(
                        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                        format_args!("The character is not mapped: {letter} (index={index})"),
                    ));
                };
                if len == 0 {
                    code[0] = letter as u8;
                    len = 1;
                } else if digit != b'0' && digit != last {
                    code[len] = digit;
                    len += 1;
                    if len == code.len() {
                        break 'letters;
                    }
                }
                last = digit;
            }
        }
        if len != 0 {
            out.append(std::str::from_utf8(&code).expect("ASCII Soundex code"))?;
        }
        Ok(RowResult::Value(()))
    }
}
