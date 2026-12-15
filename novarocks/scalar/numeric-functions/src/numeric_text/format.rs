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

use super::internal;
use novarocks_functions::{
    FunctionBindingRequest, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{
            Primitive, RowFailure, RowFunction, RowResult, RowWork, ScalarPrimitive, Text,
            TextPreflight, TextWriter,
        },
    },
};
use std::{io::Write, marker::PhantomData};

pub(super) struct FormatNumber<T>(PhantomData<fn() -> T>);
impl<T> Default for FormatNumber<T> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

trait Count {
    fn count(self) -> i64;
}
impl Count for i64 {
    fn count(self) -> i64 {
        self
    }
}
impl Count for f64 {
    fn count(self) -> i64 {
        // Java long conversion truncates toward zero, saturates infinities and maps NaN to zero.
        self as i64
    }
}

impl<T: ScalarPrimitive> RowFunction for FormatNumber<T>
where
    T::Native: Count,
{
    type Inputs = Primitive<T>;
    type Output = Text;
    type State = ();
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Batch;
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
        value: Option<T::Native>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(format_number(value.count())?.len))
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<T::Native>,
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        writer.append(format_number(value.count())?.as_str()?)?;
        Ok(RowResult::Value(()))
    }
}

const MAX_FORMAT_BYTES: usize = 9; // "-9223.37Q" is the widest possible output.
struct FormattedNumber {
    bytes: [u8; MAX_FORMAT_BYTES],
    len: usize,
}

impl FormattedNumber {
    fn as_str(&self) -> Result<&str, KernelFailure> {
        std::str::from_utf8(&self.bytes[..self.len])
            .map_err(|_| internal("Formatted number contains invalid UTF-8"))
    }
}

fn round_half_up(value: f64, scale: u64) -> u64 {
    if value == 0.0 {
        return 0;
    }
    // All scaled nonzero counts are normal and in [1, 9224). Multiplying
    // their exact binary significand by up to 100 fits u64. Multiplying
    // the f64 itself could turn a value just below a half into an exact tie.
    let bits = value.to_bits();
    let exponent = (bits >> 52) as u32;
    let significand = (bits & ((1 << 52) - 1)) | (1 << 52);
    let shift = 1023 + 52 - exponent;
    (significand * scale + (1 << (shift - 1))) >> shift
}

fn format_number(count: i64) -> Result<FormattedNumber, KernelFailure> {
    let mut scaled = count as f64;
    let mut suffix = "";
    for unit in ["K", "M", "B", "T", "Q"] {
        if scaled.abs() < 1000.0 {
            break;
        }
        scaled /= 1000.0;
        suffix = unit;
    }
    let scale = if scaled < 10.0 {
        100
    } else if scaled < 100.0 {
        10
    } else {
        1
    };
    let scaled_integer = round_half_up(scaled.abs(), scale);
    let integer = scaled_integer / scale;
    let decimals = scaled_integer % scale;
    let sign = if count < 0 { "-" } else { "" };
    let mut bytes = [0; MAX_FORMAT_BYTES];
    let mut output = &mut bytes[..];
    let written = match (scale, decimals) {
        (_, 0) => write!(output, "{sign}{integer}{suffix}"),
        (100, d) if !d.is_multiple_of(10) => {
            write!(output, "{sign}{integer}.{d:02}{suffix}")
        }
        (100, d) => write!(output, "{sign}{integer}.{}{suffix}", d / 10),
        (_, d) => write!(output, "{sign}{integer}.{d}{suffix}"),
    };
    written.map_err(|_| internal("Formatted number exceeds its maximum byte length"))?;
    let len = MAX_FORMAT_BYTES - output.len();
    Ok(FormattedNumber { bytes, len })
}
