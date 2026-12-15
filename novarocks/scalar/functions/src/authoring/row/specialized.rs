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

//! Readers with additional invocation-local work.

use super::runtime::{Arguments, InputStorage, Inputs};
use super::{Bytes, RowFailure, RowInputs, RowWork, Text, TextValue, private};
use crate::like::{LikeError, LikeObservation, like_in_observed};
use crate::{FunctionValueType, KernelFailure, Selection};
use novarocks_scalar_types::CompileCheckpoints;

/// Read a pattern as text and provide instance-local matching scratch.
pub struct LikePattern;

impl private::Inputs for LikePattern {}
impl RowInputs for LikePattern {
    type Values<'batch, 'row, 'control: 'row> = Option<TextValue<'batch, 'row, 'control>>;
}
impl Inputs for LikePattern {
    type Bound<'batch> = <Text as Inputs>::Bound<'batch>;
    const PATTERN: bool = true;
    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        Text::validate(types, work)
    }
    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        Text::bind(args, work)
    }
    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        Text::read(bound, ordinal, row, work)
    }
}

impl RowWork<'_> {
    /// Match one demanded pattern. The original host owns its temporary tokens.
    pub fn like_match(
        &self,
        text: &str,
        pattern: &str,
        escape: Option<&str>,
    ) -> Result<bool, RowFailure> {
        if self.host.is_some() && self.pattern.is_none() {
            return Err(crate::kernel_control::invalid("LIKE pattern reader is missing").into());
        }
        let mut storage = self
            .pattern
            .map(|cell| cell.try_borrow_mut())
            .transpose()
            .map_err(|_| crate::kernel_control::invalid("LIKE pattern storage already in use"))?;
        like_in_observed(
            text,
            pattern,
            escape,
            storage.as_deref_mut(),
            &mut |event| match event {
                LikeObservation::Step => self.charge(1),
                LikeObservation::OpaqueBoundary => self.checkpoints.borrow_mut().flush(),
            },
        )
        .map_err(|error| match error {
            LikeError::Pattern(cause) => RowFailure::data(cause),
            LikeError::Operation(cause) | LikeError::Host(cause) => RowFailure::Call(cause),
        })
    }
}

/// Decode exactly N bytes. A width mismatch is delivered to the row body
/// for its domain diagnostic, after funding the exact number of errors.
pub struct ByteWord<const N: usize>;
impl<const N: usize> private::Inputs for ByteWord<N> {}
impl<const N: usize> RowInputs for ByteWord<N> {
    type Values<'batch, 'row, 'control: 'row> =
        Option<Result<[u8; N], std::array::TryFromSliceError>>;
}
impl<const N: usize> Inputs for ByteWord<N> {
    type Bound<'batch> = <Bytes as Inputs>::Bound<'batch>;
    const BYTE_INPUT: bool = true;
    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        Bytes::validate(types, work)
    }
    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        Bytes::bind(args, work)
    }
    fn width_errors<'batch>(
        bound: &Self::Bound<'batch>,
        selection: Selection<'_>,
        work: &RowWork<'_>,
    ) -> Result<Option<usize>, KernelFailure> {
        let mut count = 0;
        for (ordinal, row) in selection.iter().enumerate() {
            work.charge(1)?;
            if Bytes::read(bound, ordinal, row, work)?.is_some_and(|value| value.byte_len() != N) {
                count += 1;
            }
        }
        Ok(Some(count))
    }
    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let Some(value) = Bytes::read(bound, ordinal, row, work)? else {
            return Ok(None);
        };
        Ok(Some(value.as_bytes()?.try_into()))
    }
}
