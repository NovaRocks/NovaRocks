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

use novarocks_functions::{
    DataFailureReason, FunctionBindingRequest, KernelFailure, RowDataError, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{
            BigInt, Double, RowFailure, RowFunction, RowResult, RowWork, Text, TextPreflight,
            TextWriter, kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};

pub(super) struct WidthBucket;
impl RowFunction for WidthBucket {
    type Inputs = ((Double, Double), (Double, BigInt));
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
        ((operand, lower), (upper, count)): (
            (Option<f64>, Option<f64>),
            (Option<f64>, Option<i64>),
        ),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let (Some(operand), Some(lower), Some(upper), Some(count)) = (operand, lower, upper, count)
        else {
            return Ok(RowResult::Null);
        };
        width_bucket(operand, lower, upper, count)
            .map(RowResult::Value)
            .map_err(|(reason, message)| {
                RowFailure::Data(RowDataError::with_static_reason(0, reason, message))
            })
    }
}

pub(super) struct Bar;
impl RowFunction for Bar {
    type Inputs = (Double, BigInt);
    type Output = Text;
    type State = ();
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Row;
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
        (percent, width): (Option<f64>, Option<i64>),
        writer: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some((percent, width)) = percent.zip(width) else {
            return Ok(RowResult::Null);
        };
        let (filled, spaces) = bar_shape(percent, width)?;
        if writer.is_view() {
            // Reject an impossible single view before scanning individual colors.
            let mut bytes = (filled as usize)
                .checked_mul(COLOR_TOKEN_BASE_BYTES + 2)
                .and_then(|n| n.checked_add(spaces)?.checked_add(RESET.len()))
                .ok_or(KernelFailure::ResourceExhausted)?;
            writer.check_lower_bound(bytes)?;
            for index in 0..filled {
                work.charge(1)?;
                bytes += usize::from(bar_ansi_color(index, width) >= 100);
            }
            writer.preflight(bytes)?;
        } else {
            // Measure this value before combining it with committed rows.
            writer.preflight(RESET.len())?;
            writer.preflight(spaces)?;
            for index in 0..filled {
                work.charge(1)?;
                let digits = if bar_ansi_color(index, width) >= 100 {
                    3
                } else {
                    2
                };
                writer.preflight(COLOR_TOKEN_BASE_BYTES + digits)?;
            }
        }
        writer.finish_preflight()?;
        for index in 0..filled {
            work.charge(1)?;
            let color = bar_ansi_color(index, width);
            let digits = [
                b'0' + (color / 100) as u8,
                b'0' + ((color / 10) % 10) as u8,
                b'0' + (color % 10) as u8,
            ];
            let first = usize::from(color < 100);
            writer.append("\x1b[38;5;")?;
            writer.append(
                std::str::from_utf8(&digits[first..]).expect("ANSI color digits are ASCII"),
            )?;
            writer.append("m█")?;
        }
        writer.append(RESET)?;
        for _ in 0..spaces {
            work.charge(1)?;
            writer.append(" ")?;
        }
        Ok(RowResult::Value(()))
    }
}

fn width_bucket(
    operand: f64,
    bound1: f64,
    bound2: f64,
    count: i64,
) -> Result<i64, (DataFailureReason, &'static str)> {
    let invalid = |message| {
        (
            DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
            message,
        )
    };
    if count <= 0 {
        return Err(invalid("bucketCount must be greater than 0"));
    }
    if operand.is_nan() {
        return Err(invalid("operand must not be NaN"));
    }
    if !bound1.is_finite() {
        return Err(invalid("first bound must be finite"));
    }
    if !bound2.is_finite() {
        return Err(invalid("second bound must be finite"));
    }
    if bound1 == bound2 {
        return Err(invalid("bounds cannot equal each other"));
    }
    let lower = bound1.min(bound2);
    let upper = bound1.max(bound2);
    let bucket = if operand < lower {
        0
    } else if operand >= upper {
        count.checked_add(1).ok_or((
            DataFailureReason::NumericOutOfRange,
            "width_bucket result exceeds BIGINT",
        ))?
    } else {
        (count as f64 * (operand - lower) / (upper - lower) + 1.0) as i64
    };
    Ok(if bound1 > bound2 {
        // Trino performs the descending transformation with Java long arithmetic.
        count.wrapping_sub(bucket).wrapping_add(1)
    } else {
        bucket
    })
}

const RESET: &str = "\x1b[0m";
const COLOR_TOKEN_BASE_BYTES: usize = "\x1b[38;5;m█".len();

fn bar_shape(percent: f64, width: i64) -> Result<(i64, usize), KernelFailure> {
    let filled = i64::from((percent * width as f64) as i32).min(width).max(0);
    let spaces =
        usize::try_from((width - filled).max(0)).map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok((filled, spaces))
}

pub(super) fn bar_ansi_color(index: i64, width: i64) -> u16 {
    // Trino interpolates hue from Java AWT's red (0) to green (1/3), at full
    // saturation and brightness, before converting to the ANSI 6×6×6 cube.
    if width == 1 {
        return 16;
    }
    let hue = (index as f64 / (width - 1) as f64) as f32 * (2.0 / 6.0);
    let angle = hue * 6.0;
    let sector = angle as i32;
    let fraction = angle - angle.floor();
    let (red, green) = match sector {
        0 => (255, ((1.0 - (1.0 - fraction)) * 255.0 + 0.5) as u16),
        1 => (((1.0 - fraction) * 255.0 + 0.5) as u16, 255),
        _ => (0, 255),
    };
    16 + red * 6 / 256 * 36 + green * 6 / 256 * 6
}
