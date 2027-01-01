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

//! OVERLAY replaces a range of code points. Only its SQL syntax selects it.

use super::super::{Hidden, INVALID_FUNCTION_ARGUMENT, MayRaise, Profile, varchar};
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    KernelFailure, ScalarCallContract,
    authoring::{
        CharacterKind, CharacterWidth, PureCompileControl, TypeSpec,
        row::{
            BigInt, RowFailure, RowFunction, RowResult, RowWork, Text, TextPreflight, TextValue,
            TextWriter,
        },
    },
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let overlay = Profile::new("$overlay")?;
    let args = vec![varchar("x"), varchar("y"), TypeSpec::Int64];
    let mut ranged = args.clone();
    ranged.push(TypeSpec::Int64);
    let result = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Sum("x", "y"));
    overlay.install(
        builder,
        Hidden,
        vec![
            overlay.row(args, result.clone(), MayRaise, Overlay),
            overlay.row(ranged, result, MayRaise, OverlayRange),
        ],
    )
}

struct Overlaid<'a> {
    head: &'a str,
    replacement: &'a str,
    tail: &'a str,
}

impl<'a> Overlaid<'a> {
    fn plan(
        value: &TextValue<'a, '_, '_>,
        replacement: &TextValue<'a, '_, '_>,
        start: i64,
        length: Option<i64>,
        work: &RowWork<'_>,
    ) -> Result<Self, RowFailure> {
        if start <= 0 {
            return Err(work.diagnostic(
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                format_args!("OVERLAY start position must be greater than 0, got: {start}"),
            ));
        }
        let replaced = match length {
            Some(length) => length.max(0).unsigned_abs(),
            None => replacement
                .chars()
                .try_fold(0u64, |count, ch| ch.map(|_| count + 1))?,
        };
        // Two non-negative BIGINT values always fit in u64.
        let first = start.unsigned_abs() - 1;
        let last = first + replaced;
        let text = value.as_str()?;
        let (mut head, mut tail) = (text.len(), text.len());
        for (index, item) in (0u64..).zip(value.char_indices()) {
            let (byte, _) = item?;
            if index == first {
                head = byte;
            }
            if index == last {
                tail = byte;
                break;
            }
        }
        Ok(Self {
            head: &text[..head],
            replacement: replacement.as_str()?,
            tail: &text[tail..],
        })
    }

    fn len(&self) -> usize {
        self.head.len() + self.replacement.len() + self.tail.len()
    }

    fn write(&self, out: &mut TextWriter<'_, '_>) -> Result<(), KernelFailure> {
        out.check_lower_bound(self.len())?;
        out.append(self.head)?;
        out.append(self.replacement)?;
        out.append(self.tail)
    }
}

struct Overlay;
impl RowFunction for Overlay {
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
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, (replacement, start)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (Option<TextValue<'batch, 'row, 'control>>, Option<i64>),
        ),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(value), Some(replacement), Some(start)) = (value, replacement, start) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(
            Overlaid::plan(&value, &replacement, start, None, work)?.len(),
        ))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, (replacement, start)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (Option<TextValue<'batch, 'row, 'control>>, Option<i64>),
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(replacement), Some(start)) = (value, replacement, start) else {
            return Ok(RowResult::Null);
        };
        Overlaid::plan(&value, &replacement, start, None, work)?.write(out)?;
        Ok(RowResult::Value(()))
    }
}

struct OverlayRange;
impl RowFunction for OverlayRange {
    type Inputs = (Text, (Text, (BigInt, BigInt)));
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
        (value, (replacement, (start, length))): (
            Option<TextValue<'batch, 'row, 'control>>,
            (
                Option<TextValue<'batch, 'row, 'control>>,
                (Option<i64>, Option<i64>),
            ),
        ),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(value), Some(replacement), Some(start), Some(length)) =
            (value, replacement, start, length)
        else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(
            Overlaid::plan(&value, &replacement, start, Some(length), work)?.len(),
        ))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (value, (replacement, (start, length))): (
            Option<TextValue<'batch, 'row, 'control>>,
            (
                Option<TextValue<'batch, 'row, 'control>>,
                (Option<i64>, Option<i64>),
            ),
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(replacement), Some(start), Some(length)) =
            (value, replacement, start, length)
        else {
            return Ok(RowResult::Null);
        };
        Overlaid::plan(&value, &replacement, start, Some(length), work)?.write(out)?;
        Ok(RowResult::Value(()))
    }
}
