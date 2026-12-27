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

use super::*;

const INVALID: DataFailureReason = DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT);

fn invalid(message: &'static str) -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(0, INVALID, message))
}

pub(super) struct Parse;

impl RowFunction for Parse {
    stateless!();
    // The diagnostic includes user-provided text.
    const REQUIRES_SCRATCH_HOST: bool = true;
    type Inputs = BorrowedText;
    type Output = ColorRow;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<&'batch str>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<Color>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        parse(input)
            .map(RowResult::Value)
            .ok_or_else(|| work.diagnostic(INVALID, format_args!("Invalid color: '{input}'")))
    }
}

fn parse(input: &str) -> Option<Color> {
    if let [b'#', r, g, b] = input.as_bytes() {
        let channel = |byte: u8| char::from(byte).to_digit(16).map(|n| n as u8 * 17);
        return Some(Color::rgb(channel(*r)?, channel(*g)?, channel(*b)?));
    }
    // Trino uses Unicode uppercase, including dotless i in WHITE. An
    // expanding mapping cannot be a single letter of a palette name.
    let uppercase = input.chars().map(|c| {
        let mut mapped = c.to_uppercase();
        match (mapped.next(), mapped.next()) {
            (Some(single), None) => single,
            _ => c,
        }
    });
    (0..).map_while(Color::from_system_index).find(|color| {
        uppercase.clone().eq(color
            .system_name()
            .unwrap()
            .chars()
            .map(|c| c.to_ascii_uppercase()))
    })
}

pub(super) struct Rgb;

impl RowFunction for Rgb {
    stateless!();
    type Inputs = (BigInt, (BigInt, BigInt));
    type Output = ColorRow;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (red, (green, blue)): (Option<i64>, (Option<i64>, Option<i64>)),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<Color>, RowFailure> {
        let (Some(red), Some(green), Some(blue)) = (red, green, blue) else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(Color::rgb(
            u8::try_from(red).map_err(|_| invalid("red must be between 0 and 255"))?,
            u8::try_from(green).map_err(|_| invalid("green must be between 0 and 255"))?,
            u8::try_from(blue).map_err(|_| invalid("blue must be between 0 and 255"))?,
        )))
    }
}

pub(super) struct Fraction;
pub(super) struct Range;

type Endpoints = (Option<Color>, Option<Color>);

impl RowFunction for Fraction {
    stateless!();
    type Inputs = (Double, (ColorRow, ColorRow));
    type Output = ColorRow;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (fraction, colors): (Option<f64>, Endpoints),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<Color>, RowFailure> {
        interpolate(fraction, colors)
    }
}

impl RowFunction for Range {
    stateless!();
    type Inputs = ((Double, (Double, Double)), (ColorRow, ColorRow));
    type Output = ColorRow;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        ((value, (low, high)), colors): ((Option<f64>, (Option<f64>, Option<f64>)), Endpoints),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<Color>, RowFailure> {
        let (Some(value), Some(low), Some(high)) = (value, low, high) else {
            return Ok(RowResult::Null);
        };
        interpolate(Some((value - low) / (high - low)), colors)
    }
}

fn interpolate(
    fraction: Option<f64>,
    (low, high): Endpoints,
) -> Result<RowResult<Color>, RowFailure> {
    let (Some(fraction), Some(low), Some(high)) = (fraction, low, high) else {
        return Ok(RowResult::Null);
    };
    if low.system_index().is_some() {
        return Err(invalid("lowColor not a valid RGB color"));
    }
    if high.system_index().is_some() {
        return Err(invalid("highColor not a valid RGB color"));
    }
    let fraction = fraction.clamp(0., 1.) as f32;
    let [h, s, b] = hsb(low);
    let [hh, ss, bb] = hsb(high);
    let mix = |start: f32, end: f32| fraction * (end - start) + start;
    Ok(RowResult::Value(to_rgb(mix(h, hh), mix(s, ss), mix(b, bb))))
}

// Trino interpolates the linear HSB components computed by java.awt.Color.
// Preserve single-precision evaluation through the final channel rounding.
fn hsb(color: Color) -> [f32; 3] {
    let [_, r, g, b] = color.raw().to_be_bytes();
    let max = r.max(g).max(b);
    let min = r.min(g).min(b);
    let brightness = f32::from(max) / 255.;
    if max == min {
        return [0., 0., brightness];
    }
    let delta = f32::from(max - min);
    let offset = |channel: u8| f32::from(max - channel) / delta;
    let hue = if max == r {
        offset(b) - offset(g)
    } else if max == g {
        2. + offset(r) - offset(b)
    } else {
        4. + offset(g) - offset(r)
    } / 6.;
    [
        if hue < 0. { hue + 1. } else { hue },
        delta / f32::from(max),
        brightness,
    ]
}

fn to_rgb(hue: f32, saturation: f32, brightness: f32) -> Color {
    let channel = |v: f32| (v * 255. + 0.5) as u8;
    let angle = (hue - hue.floor()) * 6.;
    let f = angle - angle.floor();
    let full = channel(brightness);
    let dark = channel(brightness * (1. - saturation));
    let down = channel(brightness * (1. - saturation * f));
    let up = channel(brightness * (1. - saturation * (1. - f)));
    let (r, g, b) = match angle as i32 {
        0 => (full, up, dark),
        1 => (down, full, dark),
        2 => (dark, full, up),
        3 => (dark, down, full),
        4 => (up, dark, full),
        _ => (full, dark, down),
    };
    Color::rgb(r, g, b)
}
