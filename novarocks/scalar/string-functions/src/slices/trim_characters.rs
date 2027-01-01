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

//! TRIM with an explicit set of code points.

use super::super::trim::{StringTrimOp, trimmed_matching};
use super::region;
use novarocks_functions::{
    FunctionBindingError, FunctionBindingRequest, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        fixed::constant_source,
        row::{RowFailure, RowFunction, RowResult, RowWork, Text, TextValue, TextWriter},
    },
    character_value::{fixed_char_padding, fixed_char_width},
    kernel_control::{compile_failure, invalid},
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use std::borrow::Cow;

pub(super) struct TrimCharacters(pub(super) StringTrimOp);

struct Members<'a> {
    ascii: u128,
    /// Searched for a non-ASCII code point. Empty when the set has none.
    other: Cow<'a, str>,
}

impl<'a> Members<'a> {
    /// A CHAR set includes the spaces that pad it to its declared width.
    fn new(text: &'a str, width: Option<usize>) -> Result<Self, KernelFailure> {
        let mut ascii = 0u128;
        let mut stored = 0;
        for ch in text.chars() {
            if ch.is_ascii() {
                ascii |= 1u128 << u32::from(ch);
            }
            stored += 1;
        }
        if let Some(width) = width
            && fixed_char_padding(width, stored)? > 0
        {
            ascii |= 1u128 << u32::from(' ');
        }
        Ok(Self {
            ascii,
            other: Cow::Borrowed(if text.is_ascii() { "" } else { text }),
        })
    }

    fn contains(&self, ch: char, work: &RowWork<'_>) -> Result<bool, KernelFailure> {
        work.charge(1)?;
        if ch.is_ascii() {
            return Ok((self.ascii >> u32::from(ch)) & 1 == 1);
        }
        work.charge(self.other.len())?;
        Ok(self.other.contains(ch))
    }
}

pub(super) struct Prepared {
    width: Option<usize>,
    constant: Option<Members<'static>>,
}

fn binding_failure(error: FunctionBindingError) -> KernelFailure {
    match error {
        FunctionBindingError::Control(cause) => compile_failure(cause),
        _ => invalid("trim character set differs from its checked constant"),
    }
}

impl RowFunction for TrimCharacters {
    type Inputs = (Text, Text);
    type Output = Text;
    type State = Prepared;
    fn prepare(
        &self,
        contract: &ScalarCallContract,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        let width = contract
            .value_argument_types()
            .nth(1)
            .and_then(fixed_char_width);
        let phase = CompilePhase::FunctionSpecialization;
        let mut work = CompileCheckpoints::try_new(control, phase).map_err(compile_failure)?;
        let source =
            constant_source(request.arguments.get(1), &mut work).map_err(binding_failure)?;
        work.finish().map_err(compile_failure)?;
        let text = source
            .map(|value| value.utf8_observed(phase, control))
            .transpose()
            .map_err(FunctionBindingError::from)
            .map_err(binding_failure)?
            .flatten();
        let constant = match text {
            Some(text) => {
                let members = Members::new(text, width)?;
                Some(Members {
                    ascii: members.ascii,
                    other: Cow::Owned(members.other.into_owned()),
                })
            }
            None => None,
        };
        Ok(Prepared { width, constant })
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        (value, characters): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(characters)) = (value, characters) else {
            return Ok(RowResult::Null);
        };
        let selected;
        let members = match &state.constant {
            Some(members) => members,
            None => {
                selected = Members::new(characters.as_str()?, state.width)?;
                &selected
            }
        };
        let text = value.as_str()?;
        let trimmed = trimmed_matching(self.0, text, |ch| members.contains(ch, work))?;
        out.borrow(value.region(region(text, trimmed))?)?;
        Ok(RowResult::Value(()))
    }
}
