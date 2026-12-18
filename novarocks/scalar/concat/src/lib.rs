// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Borrowed UTF-8 row measurement and ordered emission shared by both evaluators.
//! Readers, observation and output storage remain owned by each caller.

const MAX_ROW_BYTES: usize = 1_048_576;

/// The original observation after a measurement branch or an emitted part.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConcatObservation {
    SeparatorMeasured,
    ValueMeasured,
    PartEnd,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConcatLength {
    Null,
    TooLong,
    Value(usize),
}

/// Measure CONCAT, stopping row reads at the first NULL or exceeded byte cap.
pub fn concat_length_observed<'s, T: AsRef<[u8]> + ?Sized + 's, C, E>(
    arguments: usize,
    context: &mut C,
    mut read: impl FnMut(&mut C, usize) -> Result<Option<&'s T>, E>,
) -> Result<ConcatLength, E> {
    let mut length = 0;
    for index in 0..arguments {
        let Some(text) = read(context, index)? else {
            return Ok(ConcatLength::Null);
        };
        let text = text.as_ref();
        if text.len() > MAX_ROW_BYTES - length {
            return Ok(ConcatLength::TooLong);
        }
        length += text.len();
    }
    Ok(ConcatLength::Value(length))
}

/// Emit the already measured, successful CONCAT row without another probe.
pub fn emit_concat_observed<'s, T: ?Sized + 's, C, E>(
    arguments: usize,
    context: &mut C,
    mut read: impl FnMut(&mut C, usize) -> Result<&'s T, E>,
    mut emit: impl FnMut(&mut C, &'s T) -> Result<(), E>,
    mut observe: impl FnMut(&mut C, ConcatObservation) -> Result<(), E>,
) -> Result<(), E> {
    for index in 0..arguments {
        let text = read(context, index)?;
        emit(context, text)?;
        observe(context, ConcatObservation::PartEnd)?;
    }
    Ok(())
}

/// Measure CONCAT_WS, retaining the caller's masked-tail access contract.
pub fn concat_ws_length_observed<'s, C, E>(
    arguments: usize,
    context: &mut C,
    mut read: impl FnMut(&mut C, usize) -> Result<Option<&'s str>, E>,
    mut visit_masked: impl FnMut(&mut C, usize) -> Result<(), E>,
    mut observe: impl FnMut(&mut C, ConcatObservation) -> Result<(), E>,
) -> Result<ConcatLength, E> {
    let separator = read(context, 0)?;
    let mut length = 0;
    let mut has_value = false;
    let mut oversize = false;
    for index in 1..arguments {
        if separator.is_none() || oversize {
            visit_masked(context, index)?;
        } else if let Some(value) = read(context, index)?
            && let Some(separator) = separator
        {
            if has_value {
                if separator.len() > MAX_ROW_BYTES - length {
                    oversize = true;
                } else {
                    length += separator.len();
                }
                observe(context, ConcatObservation::SeparatorMeasured)?;
            }
            if !oversize {
                if value.len() > MAX_ROW_BYTES - length {
                    oversize = true;
                } else {
                    length += value.len();
                }
                has_value = true;
                observe(context, ConcatObservation::ValueMeasured)?;
            }
        }
        observe(context, ConcatObservation::PartEnd)?;
    }
    Ok(if separator.is_none() {
        ConcatLength::Null
    } else if oversize {
        ConcatLength::TooLong
    } else {
        ConcatLength::Value(length)
    })
}

/// Emit a successful CONCAT_WS row, including separators between empty parts.
pub fn emit_concat_ws_observed<'s, C, E>(
    arguments: usize,
    context: &mut C,
    mut separator: impl FnMut(&mut C) -> Result<&'s str, E>,
    mut read: impl FnMut(&mut C, usize) -> Result<Option<&'s str>, E>,
    mut emit: impl FnMut(&mut C, &'s str) -> Result<(), E>,
    mut observe: impl FnMut(&mut C, ConcatObservation) -> Result<(), E>,
) -> Result<(), E> {
    let separator = separator(context)?;
    let mut has_value = false;
    for index in 1..arguments {
        if let Some(value) = read(context, index)? {
            if has_value {
                emit(context, separator)?;
            }
            emit(context, value)?;
            has_value = true;
        }
        observe(context, ConcatObservation::PartEnd)?;
    }
    Ok(())
}
