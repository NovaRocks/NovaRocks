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

use super::{
    MayRaise, NoRowError, Profile, Public, fixed, invalid_argument, total, trim, unicode, varchar,
};
use icu_normalizer::{ComposingNormalizer, DecomposingNormalizer};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, KernelFailure,
    ScalarCallContract,
    authoring::{
        CharacterKind, CharacterWidth, PureCompileControl, TypeSpec,
        row::{
            BigInt, ByteValue, Bytes, Integer, RowFailure, RowFunction, RowResult, RowWork, Text,
            TextValue, TextWriter,
        },
    },
    character_value::fixed_char_width,
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{Binary, Int32, Int64, Utf8};
    let x = varchar("x");
    let y = varchar("y");
    let one = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Fixed(1));
    let length = Profile::new("length", "string-measure-profile-v1")?;
    length.install(
        builder,
        Public,
        vec![
            total(length.row(vec![x.clone()], Int64, NoRowError, CharacterLength)),
            total(length.row(vec![fixed()], Int64, NoRowError, CharacterLength)),
            total(length.row(vec![Binary], Int64, NoRowError, ByteLength)),
        ],
    )?;
    let chr = Profile::new("chr", "string-measure-profile-v1")?;
    chr.install(
        builder,
        Public,
        vec![chr.row(vec![Int64], one.clone(), MayRaise, Chr)],
    )?;
    let code = Profile::new("codepoint", "string-measure-profile-v1")?;
    code.install(
        builder,
        Public,
        vec![code.row(vec![one], Int32, MayRaise, Codepoint)],
    )?;
    let position = Profile::new("strpos", "string-locate-profile-v1")?;
    position.install(
        builder,
        Public,
        vec![
            total(position.row(vec![x.clone(), y.clone()], Int64, NoRowError, FirstPosition)),
            total(position.row(vec![x.clone(), y.clone(), Int64], Int64, MayRaise, Position)),
        ],
    )?;
    let normalize = Profile::new("normalize", "string-case-profile-v1")?;
    normalize.install(
        builder,
        Public,
        vec![normalize.row(vec![x.clone(), y], Utf8, MayRaise, Normalize)],
    )?;
    for (name, op) in [("lower", Case::Lower), ("upper", Case::Upper)] {
        let case = Profile::new(name, "string-case-profile-v1")?;
        case.install(
            builder,
            Public,
            vec![
                total(case.row(vec![x.clone()], x.clone(), NoRowError, op)),
                total(case.row(vec![fixed()], fixed(), NoRowError, op)),
            ],
        )?;
    }
    let title = Profile::new("title_case", "string-initcap-profile-v1")?;
    title.install(
        builder,
        Public,
        vec![
            title.row(vec![x.clone()], x, NoRowError, Case::Title),
            title.row(vec![fixed()], fixed(), NoRowError, Case::Title),
        ],
    )
}

struct CharacterLength;
impl RowFunction for CharacterLength {
    type Inputs = Text;
    type Output = BigInt;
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        value: Option<TextValue<'batch, 'row, 'control>>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        if let Some(width) = width {
            return Ok(RowResult::Value(*width as i64));
        }
        let mut count = 0;
        for ch in value.chars() {
            ch?;
            count += 1;
        }
        Ok(RowResult::Value(count))
    }
}

struct ByteLength;
impl RowFunction for ByteLength {
    type Inputs = Bytes;
    type Output = BigInt;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        value: Option<ByteValue<'batch, 'row, 'control>>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(value.byte_len() as i64))
    }
}

struct Chr;
impl RowFunction for Chr {
    type Inputs = BigInt;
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        value: Option<i64>,
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        let ch = u32::try_from(value)
            .ok()
            .and_then(char::from_u32)
            .ok_or_else(|| invalid_argument("Not a valid Unicode code point"))?;
        out.append_char(ch)?;
        Ok(RowResult::Value(()))
    }
}

struct Codepoint;
impl RowFunction for Codepoint {
    type Inputs = Text;
    type Output = Integer;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        value: Option<TextValue<'batch, 'row, 'control>>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        let mut chars = value.chars();
        match (chars.next().transpose()?, chars.next().transpose()?) {
            (Some(ch), None) => Ok(RowResult::Value(ch as i32)),
            _ => Err(invalid_argument(
                "Input string must be a single character string",
            )),
        }
    }
}

struct FirstPosition;
impl RowFunction for FirstPosition {
    type Inputs = (Text, Text);
    type Output = BigInt;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (haystack, needle): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let (Some(haystack), Some(needle)) = (haystack, needle) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(strpos(
            haystack.as_str()?,
            needle.as_str()?,
            1,
            false,
            work,
        )?))
    }
}

struct Position;
impl RowFunction for Position {
    type Inputs = (Text, (Text, BigInt));
    type Output = BigInt;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (haystack, (needle, instance)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (Option<TextValue<'batch, 'row, 'control>>, Option<i64>),
        ),
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let (Some(haystack), Some(needle), Some(instance)) = (haystack, needle, instance) else {
            return Ok(RowResult::Null);
        };
        if instance == 0 || instance == i64::MIN {
            return Err(invalid_argument(
                "'instance' must be a positive or negative number.",
            ));
        }
        Ok(RowResult::Value(strpos(
            haystack.as_str()?,
            needle.as_str()?,
            instance.unsigned_abs(),
            instance < 0,
            work,
        )?))
    }
}

#[derive(Clone, Copy)]
enum Case {
    Lower,
    Upper,
    Title,
}

impl RowFunction for Case {
    type Inputs = Text;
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        value: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        let mut new_word = true;
        for ch in value.chars() {
            let ch = ch?;
            let mapped = match self {
                Self::Lower => unicode::lowercase(ch),
                Self::Upper => unicode::uppercase(ch),
                Self::Title => {
                    let space = trim::trino_whitespace(ch);
                    let mapped = if space {
                        ch
                    } else if new_word {
                        unicode::titlecase(ch)
                    } else {
                        unicode::lowercase(ch)
                    };
                    new_word = space;
                    mapped
                }
            };
            out.append_char(mapped)?;
        }
        Ok(RowResult::Value(()))
    }
}

struct Normalize;
impl RowFunction for Normalize {
    type Inputs = (Text, Text);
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, form): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(form)) = (value, form) else {
            return Ok(RowResult::Null);
        };
        let form = NormalizationForm::from_argument(form.as_str()?).ok_or_else(|| {
            invalid_argument("Normalization form must be one of [NFD, NFC, NFKD, NFKC]")
        })?;
        form.visit(value.as_str()?, work, |ch| out.append_char(ch))?;
        Ok(RowResult::Value(()))
    }
}
fn strpos(
    haystack: &str,
    needle: &str,
    instance: u64,
    reverse: bool,
    work: &RowWork<'_>,
) -> Result<i64, KernelFailure> {
    if needle.is_empty() {
        return Ok(1);
    }
    if instance > haystack.len() as u64 {
        return Ok(0);
    }
    // Every nonempty match starts at a distinct code point, even when
    // matches overlap. Observe the source while deriving that upper bound.
    let mut characters = 0;
    for character in haystack.chars() {
        work.charge(character.len_utf8())?;
        characters += 1;
    }
    if instance > characters {
        return Ok(0);
    }
    let mut range = 0..haystack.len();
    let mut matched = 0;
    while matched < instance {
        let part = &haystack[range.clone()];
        let found = work.opaque(|| {
            if reverse {
                part.rfind(needle)
            } else {
                part.find(needle)
            }
        })?;
        let Some(found) = found else {
            return Ok(0);
        };
        let start = range.start + found;
        matched += 1;
        if matched == instance {
            let mut position = 1;
            for character in haystack[..start].chars() {
                work.charge(character.len_utf8())?;
                position += 1;
            }
            return Ok(position);
        }
        // Resume at the next candidate boundary, including overlapping matches.
        let remaining = if reverse {
            let end = start + needle.len();
            haystack[..end]
                .char_indices()
                .next_back()
                .map(|(byte, _)| byte)
        } else {
            haystack[start..]
                .char_indices()
                .nth(1)
                .map(|(byte, _)| start + byte)
        };
        let Some(boundary) = remaining else {
            return Ok(0);
        };
        if reverse {
            range.end = boundary;
        } else {
            range.start = boundary;
        }
        work.charge(1)?;
    }
    Ok(0)
}

#[derive(Clone, Copy)]
enum NormalizationForm {
    Nfc,
    Nfd,
    Nfkc,
    Nfkd,
}

impl NormalizationForm {
    fn from_argument(form: &str) -> Option<Self> {
        match form {
            "NFC" => Some(Self::Nfc),
            "NFD" => Some(Self::Nfd),
            "NFKC" => Some(Self::Nfkc),
            "NFKD" => Some(Self::Nfkd),
            _ => None,
        }
    }

    fn visit(
        self,
        text: &str,
        work: &RowWork<'_>,
        mut visit: impl FnMut(char) -> Result<(), KernelFailure>,
    ) -> Result<(), KernelFailure> {
        let mut start = 0;
        for (byte, character) in text.char_indices() {
            work.charge(1)?;
            if !unicode::assigned_in_unicode_16(character) {
                // The reference did not assign this scalar. Normalization
                // treats it as an unchanged starter and breaks the segment.
                self.visit_segment(&text[start..byte], &mut visit)?;
                visit(character)?;
                start = byte + character.len_utf8();
            }
        }
        self.visit_segment(&text[start..], visit)
    }

    fn visit_segment(
        self,
        text: &str,
        visit: impl FnMut(char) -> Result<(), KernelFailure>,
    ) -> Result<(), KernelFailure> {
        match self {
            Self::Nfc => ComposingNormalizer::new_nfc()
                .normalize_iter(text.chars())
                .try_for_each(visit),
            Self::Nfd => DecomposingNormalizer::new_nfd()
                .normalize_iter(text.chars())
                .try_for_each(visit),
            Self::Nfkc => ComposingNormalizer::new_nfkc()
                .normalize_iter(text.chars())
                .try_for_each(visit),
            Self::Nfkd => DecomposingNormalizer::new_nfkd()
                .normalize_iter(text.chars())
                .try_for_each(visit),
        }
    }
}
