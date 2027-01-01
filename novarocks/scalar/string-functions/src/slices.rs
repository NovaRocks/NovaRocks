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
    MayRaise, NoRowError, Profile, Public, fixed, fixed_width, invalid_argument,
    trim::{StringTrimOp, trimmed_observed},
    varchar,
};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, KernelFailure,
    ScalarCallContract,
    authoring::{
        CharacterKind, CharacterWidth, PureCompileControl, TypeSpec,
        row::{
            BigInt, ByteValue, ByteWriter, Bytes, RowFailure, RowFunction, RowResult, RowWork,
            Text, TextPreflight, TextValue, TextWriter,
        },
    },
    character_value::{fixed_char_padding, fixed_char_width},
    string_split_part_core,
};
use std::ops::Range;

mod overlay;
mod translate;
mod trim_characters;
use translate::Translate;
use trim_characters::TrimCharacters;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{Binary, Int64, Utf8};
    let x = varchar("x");
    let y = varchar("y");
    let z = varchar("z");
    for (name, op) in [
        ("trim", StringTrimOp::Both),
        ("ltrim", StringTrimOp::Left),
        ("rtrim", StringTrimOp::Right),
    ] {
        let trim = Profile::new(name)?;
        let mut rows = vec![
            trim.row(vec![x.clone()], x.clone(), NoRowError, op),
            trim.row(vec![fixed()], x.clone(), NoRowError, op),
        ];
        // A CHAR set needs its own overloads. The coercion to VARCHAR drops
        // the padding, and a padding space is a member of the set.
        for source in [x.clone(), fixed()] {
            for characters in [y.clone(), fixed_width("y")] {
                rows.push(trim.row(
                    vec![source.clone(), characters],
                    x.clone(),
                    NoRowError,
                    TrimCharacters(op),
                ));
            }
        }
        trim.install(builder, Public, rows)?;
    }
    overlay::register(builder)?;
    for (name, left) in [("lpad", true), ("rpad", false)] {
        let pad = Profile::new(name)?;
        let mut rows = Vec::new();
        if left {
            rows.push(pad.row(
                vec![fixed(), Int64, y.clone()],
                Utf8,
                MayRaise,
                Pad { left },
            ));
        }
        rows.push(pad.row(
            vec![x.clone(), Int64, y.clone()],
            Utf8,
            MayRaise,
            Pad { left },
        ));
        rows.push(pad.row(
            vec![Binary, Int64, Binary],
            Binary,
            MayRaise,
            PadBytes { left },
        ));
        pad.install(builder, Public, rows)?;
    }
    for name in ["substr", "substring"] {
        let sub = Profile::new(name)?;
        let mut rows = Vec::new();
        for ty in [x.clone(), fixed()] {
            rows.push(sub.row(vec![ty.clone(), Int64], x.clone(), NoRowError, Suffix));
            rows.push(sub.row(vec![ty, Int64, Int64], x.clone(), NoRowError, Substring));
        }
        if name == "substr" {
            rows.push(sub.row(vec![Binary, Int64], Binary, NoRowError, ByteSuffix));
            rows.push(sub.row(
                vec![Binary, Int64, Int64],
                Binary,
                NoRowError,
                ByteSubstring,
            ));
        }
        sub.install(builder, Public, rows)?;
    }
    let part = Profile::new("split_part")?;
    part.install(
        builder,
        Public,
        vec![part.row(
            vec![x.clone(), y.clone(), Int64],
            x.clone(),
            MayRaise,
            SplitPart,
        )],
    )?;
    let replace = Profile::new("replace")?;
    let result = TypeSpec::Character(
        CharacterKind::Varchar,
        CharacterWidth::Replace {
            source: "x",
            replacement: "z",
        },
    );
    replace.install(
        builder,
        Public,
        vec![
            replace.row(vec![x.clone(), y.clone()], x.clone(), NoRowError, Remove),
            replace.row(
                vec![x.clone(), y.clone(), z.clone()],
                result,
                NoRowError,
                Replace,
            ),
        ],
    )?;
    let translate = Profile::new("translate")?;
    translate.install(
        builder,
        Public,
        vec![translate.row(vec![x, y, z], Utf8, NoRowError, Translate)],
    )
}

pub(super) fn region(source: &str, part: &str) -> Range<usize> {
    if part.is_empty() {
        return 0..0;
    }
    let start = part.as_ptr() as usize - source.as_ptr() as usize;
    start..start + part.len()
}

impl RowFunction for StringTrimOp {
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
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        let text = value.as_str()?;
        let trimmed = trimmed_observed(*self, text, || work.charge(1))?;
        out.borrow(value.region(region(text, trimmed))?)?;
        Ok(RowResult::Value(()))
    }
}

fn substring(
    value: TextValue<'_, '_, '_>,
    width: Option<usize>,
    position: i64,
    length: Option<i64>,
    out: &mut TextWriter<'_, '_>,
) -> Result<RowResult<()>, RowFailure> {
    if position == 0 || length.is_some_and(|n| n <= 0) {
        return Ok(RowResult::Value(()));
    }
    let count = if let Some(width) = width {
        width
    } else if position < 0 {
        value.chars().try_fold(0usize, |n, ch| ch.map(|_| n + 1))?
    } else {
        value.byte_len()
    };
    let Some(range) = value_range(count, position, length) else {
        return Ok(RowResult::Value(()));
    };
    let mut start = value.byte_len();
    let mut end = start;
    let mut stored = 0;
    for (index, item) in value.char_indices().enumerate() {
        let (byte, _) = item?;
        if index == range.start {
            start = byte;
        }
        if index == range.end {
            end = byte;
            if width.is_none() {
                break;
            }
        }
        stored += 1;
    }
    let spaces = if let Some(width) = width {
        fixed_char_padding(width, stored)?;
        range.end.saturating_sub(range.start.max(stored))
    } else {
        0
    };
    if spaces == 0 {
        out.borrow(value.region(start..end)?)?;
    } else {
        out.check_lower_bound(end - start + spaces)?;
        out.append(&value.as_str()?[start..end])?;
        for _ in 0..spaces {
            out.append(" ")?;
        }
    }
    Ok(RowResult::Value(()))
}

struct Suffix;
impl RowFunction for Suffix {
    type Inputs = (Text, BigInt);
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        (value, position): (Option<TextValue<'batch, 'row, 'control>>, Option<i64>),
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(position)) = (value, position) else {
            return Ok(RowResult::Null);
        };
        let length = None;
        substring(value, *width, position, length, out)
    }
}

struct Substring;
impl RowFunction for Substring {
    type Inputs = (Text, (BigInt, BigInt));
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        (value, (position, length)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (Option<i64>, Option<i64>),
        ),
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(position)) = (value, position) else {
            return Ok(RowResult::Null);
        };
        let Some(length) = length else {
            return Ok(RowResult::Null);
        };
        let length = Some(length);
        substring(value, *width, position, length, out)
    }
}

struct ByteSuffix;
impl RowFunction for ByteSuffix {
    type Inputs = (Bytes, BigInt);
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, position): (Option<ByteValue<'batch, 'row, 'control>>, Option<i64>),
        out: &mut ByteWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(position)) = (value, position) else {
            return Ok(RowResult::Null);
        };
        let length = None;
        if let Some(range) = value_range(value.byte_len(), position, length) {
            out.borrow(value.region(range)?)?;
        }
        Ok(RowResult::Value(()))
    }
}

struct ByteSubstring;
impl RowFunction for ByteSubstring {
    type Inputs = (Bytes, (BigInt, BigInt));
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, (position, length)): (
            Option<ByteValue<'batch, 'row, 'control>>,
            (Option<i64>, Option<i64>),
        ),
        out: &mut ByteWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(position)) = (value, position) else {
            return Ok(RowResult::Null);
        };
        let Some(length) = length else {
            return Ok(RowResult::Null);
        };
        let length = Some(length);
        if let Some(range) = value_range(value.byte_len(), position, length) {
            out.borrow(value.region(range)?)?;
        }
        Ok(RowResult::Value(()))
    }
}

struct SplitPart;
impl RowFunction for SplitPart {
    type Inputs = (Text, (Text, BigInt));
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
        (value, (delimiter, index)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (Option<TextValue<'batch, 'row, 'control>>, Option<i64>),
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(delimiter), Some(index)) = (value, delimiter, index) else {
            return Ok(RowResult::Null);
        };
        if index <= 0 {
            return Err(invalid_argument("Index must be greater than zero"));
        }
        let text = value.as_str()?;
        let Some(part) = string_split_part_core::project(
            text,
            delimiter.as_str()?,
            index,
            &mut SelectedProjection { work },
        )?
        else {
            return Ok(RowResult::Null);
        };
        out.borrow(value.region(region(text, part))?)?;
        Ok(RowResult::Value(()))
    }
}

fn target_length(length: i64, fill_len: usize) -> Result<usize, RowFailure> {
    if !(0..=i64::from(i32::MAX)).contains(&length) {
        return Err(invalid_argument(
            "Target length must be in the range [0..2147483647]",
        ));
    }
    if fill_len == 0 {
        return Err(invalid_argument("Padding must not be empty"));
    }
    Ok(length as usize)
}
struct Pad {
    left: bool,
}
struct PadBytes {
    left: bool,
}

struct Padding<'a> {
    source: &'a str,
    spaces: usize,
    fill: &'a str,
    cycles: usize,
    tail: usize,
}
impl<'a> Padding<'a> {
    fn plan(
        source: &'a str,
        width: Option<usize>,
        length: i64,
        fill: &'a str,
        work: &RowWork<'_>,
    ) -> Result<Self, RowFailure> {
        let target = target_length(length, fill.len())?;
        let mut stored = 0;
        let mut end = source.len();
        for (byte, _) in source.char_indices() {
            work.charge(1)?;
            if stored == target {
                end = byte;
                break;
            }
            stored += 1;
        }
        let spaces = if let Some(width) = width {
            fixed_char_padding(width, stored)?.min(target - stored)
        } else {
            0
        };
        let missing = target - stored - spaces;
        let (cycles, tail) = if missing == 0 {
            (0, 0)
        } else {
            let count = fill
                .chars()
                .try_fold(0usize, |n, _| work.charge(1).map(|_| n + 1))?;
            let mut tail = 0;
            for ch in fill.chars().take(missing % count) {
                work.charge(1)?;
                tail += ch.len_utf8();
            }
            (missing / count, tail)
        };
        Ok(Self {
            source: &source[..end],
            spaces,
            fill,
            cycles,
            tail,
        })
    }
    fn len(&self) -> usize {
        // Both the target character count and every UTF-8 scalar have a fixed maximum.
        self.source.len() + self.spaces + self.cycles * self.fill.len() + self.tail
    }
    fn write_fill(&self, out: &mut TextWriter<'_, '_>) -> Result<(), KernelFailure> {
        for _ in 0..self.cycles {
            out.append(self.fill)?;
        }
        out.append(&self.fill[..self.tail])
    }
}

impl RowFunction for Pad {
    type Inputs = (Text, (BigInt, Text));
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
        (source, (length, fill)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (Option<i64>, Option<TextValue<'batch, 'row, 'control>>),
        ),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(source), Some(length), Some(fill)) = (source, length, fill) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(
            Padding::plan(source.as_str()?, *width, length, fill.as_str()?, work)?.len(),
        ))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        (source, (length, fill)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (Option<i64>, Option<TextValue<'batch, 'row, 'control>>),
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(source), Some(length), Some(fill)) = (source, length, fill) else {
            return Ok(RowResult::Null);
        };
        let plan = Padding::plan(source.as_str()?, *width, length, fill.as_str()?, work)?;
        out.check_lower_bound(plan.len())?;
        if plan.spaces == 0 && plan.cycles == 0 && plan.tail == 0 {
            out.borrow(source.region(0..plan.source.len())?)?;
        } else {
            if self.left {
                plan.write_fill(out)?;
            }
            out.append(plan.source)?;
            for _ in 0..plan.spaces {
                out.append(" ")?;
            }
            if !self.left {
                plan.write_fill(out)?;
            }
        }
        Ok(RowResult::Value(()))
    }
}

impl RowFunction for PadBytes {
    type Inputs = (Bytes, (BigInt, Bytes));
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
        (source, (length, fill)): (
            Option<ByteValue<'batch, 'row, 'control>>,
            (Option<i64>, Option<ByteValue<'batch, 'row, 'control>>),
        ),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(_), Some(length), Some(fill)) = (source, length, fill) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(target_length(length, fill.byte_len())?))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (source, (length, fill)): (
            Option<ByteValue<'batch, 'row, 'control>>,
            (Option<i64>, Option<ByteValue<'batch, 'row, 'control>>),
        ),
        out: &mut ByteWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(source), Some(length), Some(fill)) = (source, length, fill) else {
            return Ok(RowResult::Null);
        };
        let target = target_length(length, fill.byte_len())?;
        out.check_lower_bound(target)?;
        if target <= source.byte_len() {
            out.borrow(source.region(0..target)?)?;
        } else {
            let missing = target - source.byte_len();
            let fill = fill.as_bytes()?;
            if !self.left {
                out.append(source.as_bytes()?)?;
            }
            for _ in 0..missing / fill.len() {
                out.append(fill)?;
            }
            out.append(&fill[..missing % fill.len()])?;
            if self.left {
                out.append(source.as_bytes()?)?;
            }
        }
        Ok(RowResult::Value(()))
    }
}

fn replace(
    text: &str,
    needle: &str,
    replacement: &str,
    work: &RowWork<'_>,
    mut emit: impl FnMut(&str) -> Result<(), KernelFailure>,
) -> Result<usize, KernelFailure> {
    let mut matches = work.opaque(|| text.match_indices(needle))?;
    let mut last = 0;
    let mut length = text.len();
    while let Some((start, part)) = work.opaque(|| matches.next())? {
        emit(&text[last..start])?;
        emit(replacement)?;
        length = (length - part.len())
            .checked_add(replacement.len())
            .ok_or(KernelFailure::ResourceExhausted)?;
        last = start + part.len();
        work.charge(1)?;
    }
    emit(&text[last..])?;
    Ok(length)
}

struct Remove;
impl RowFunction for Remove {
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
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, needle): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(value), Some(needle)) = (value, needle) else {
            return Ok(RowResult::Null);
        };
        let replacement = "";
        Ok(RowResult::Value(replace(
            value.as_str()?,
            needle.as_str()?,
            replacement,
            work,
            |_| Ok(()),
        )?))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, needle): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(needle)) = (value, needle) else {
            return Ok(RowResult::Null);
        };
        let replacement = "";
        replace(value.as_str()?, needle.as_str()?, replacement, work, |s| {
            out.append(s)
        })?;
        Ok(RowResult::Value(()))
    }
}

struct Replace;
impl RowFunction for Replace {
    type Inputs = (Text, (Text, Text));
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
        (value, (needle, replacement)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (
                Option<TextValue<'batch, 'row, 'control>>,
                Option<TextValue<'batch, 'row, 'control>>,
            ),
        ),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(value), Some(needle), Some(replacement)) = (value, needle, replacement) else {
            return Ok(RowResult::Null);
        };
        let replacement = replacement.as_str()?;
        Ok(RowResult::Value(replace(
            value.as_str()?,
            needle.as_str()?,
            replacement,
            work,
            |_| Ok(()),
        )?))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, (needle, replacement)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (
                Option<TextValue<'batch, 'row, 'control>>,
                Option<TextValue<'batch, 'row, 'control>>,
            ),
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(needle), Some(replacement)) = (value, needle, replacement) else {
            return Ok(RowResult::Null);
        };
        let replacement = replacement.as_str()?;
        replace(value.as_str()?, needle.as_str()?, replacement, work, |s| {
            out.append(s)
        })?;
        Ok(RowResult::Value(()))
    }
}
fn value_range(width: usize, position: i64, length: Option<i64>) -> Option<Range<usize>> {
    if position == 0 || length.is_some_and(|n| n <= 0) {
        return None;
    }
    let start = if position > 0 {
        usize::try_from(position - 1).ok()?
    } else {
        width.checked_sub(usize::try_from(position.unsigned_abs()).ok()?)?
    };
    let available = width.checked_sub(start)?;
    let count = length.map_or(available, |length| {
        usize::try_from(length).unwrap_or(available).min(available)
    });
    Some(start..start + count)
}

struct SelectedProjection<'work, 'control> {
    work: &'work RowWork<'control>,
}
impl<'a> string_split_part_core::SplitProjection<'a> for SelectedProjection<'_, '_> {
    type Error = KernelFailure;
    type Output = Option<&'a str>;
    fn empty(&mut self) -> Result<Option<&'a str>, KernelFailure> {
        Ok(None)
    }
    fn text(&mut self, text: &'a str) -> Result<Option<&'a str>, KernelFailure> {
        Ok(Some(text))
    }
    fn character(&mut self, tail: &'a str, ch: char) -> Result<Option<&'a str>, KernelFailure> {
        Ok(Some(&tail[..ch.len_utf8()]))
    }
    fn observe_character(&mut self, ch: char) -> Result<(), KernelFailure> {
        for _ in 0..ch.len_utf8() {
            self.work.charge(1)?;
        }
        Ok(())
    }
    fn step(&mut self) -> Result<(), KernelFailure> {
        self.work.charge(1)
    }
    fn flush(&mut self) -> Result<(), KernelFailure> {
        self.work.opaque(|| ())
    }
}
