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

pub(super) struct StringValue;
pub(super) struct IntegerValue;
pub(super) struct DoubleValue;
pub(super) struct BooleanValue;

fn ansi(color: Color) -> u8 {
    if let Some(index) = color.system_index() {
        return index;
    }
    let [_, r, g, b] = color.raw().to_be_bytes();
    let level = |value| (u16::from(value) * 6 / 256) as u8;
    16 + level(r) * 36 + level(g) * 6 + level(b)
}

fn render(
    text: &str,
    color: Color,
    writer: &mut TextWriter<'_, '_>,
) -> Result<RowResult<()>, RowFailure> {
    const PREFIX: &str = "\x1b[38;5;";
    const RESET: &str = "\x1b[0m";
    let index = ansi(color);
    let digits = [
        b'0' + index / 100,
        b'0' + (index / 10) % 10,
        b'0' + index % 10,
    ];
    let start = usize::from(index < 100) + usize::from(index < 10);
    let code = std::str::from_utf8(&digits[start..]).expect("ANSI index is ASCII");
    writer.preflight(PREFIX.len() + code.len() + 1 + RESET.len())?;
    writer.preflight(text.len())?;
    writer.finish_preflight()?;
    writer.append(PREFIX)?;
    writer.append(code)?;
    writer.append("m")?;
    writer.append(text)?;
    writer.append(RESET)?;
    Ok(RowResult::Value(()))
}

impl RowFunction for StringValue {
    stateless!();
    type Inputs = (BorrowedText, ColorRow);
    type Output = Text;
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Row;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (value, color): (Option<&'batch str>, Option<Color>),
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(color)) = (value, color) else {
            return Ok(RowResult::Null);
        };
        render(value, color, writer)
    }
}

impl RowFunction for IntegerValue {
    stateless!();
    type Inputs = (BigInt, ColorRow);
    type Output = Text;
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Row;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (value, color): (Option<i64>, Option<Color>),
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        use std::io::Write;
        let (Some(value), Some(color)) = (value, color) else {
            return Ok(RowResult::Null);
        };
        let mut buffer = [0; 20];
        let mut remaining = &mut buffer[..];
        write!(remaining, "{value}").expect("BIGINT has at most 20 decimal characters");
        let size = 20 - remaining.len();
        let text = std::str::from_utf8(&buffer[..size]).expect("BIGINT is ASCII");
        render(text, color, writer)
    }
}

impl RowFunction for DoubleValue {
    stateless!();
    type Inputs = (Double, ColorRow);
    type Output = Text;
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Row;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (value, color): (Option<f64>, Option<Color>),
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(value), Some(color)) = (value, color) else {
            return Ok(RowResult::Null);
        };
        let text = novarocks_functions::json_value::java_double_text(value);
        render(text.as_ref(), color, writer)
    }
}

impl RowFunction for BooleanValue {
    stateless!();
    type Inputs = Boolean;
    type Output = Text;
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Row;

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<bool>,
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        let (text, index) = if value { ("✓", 2) } else { ("✗", 1) };
        render(
            text,
            Color::from_system_index(index).expect("green and red are palette colors"),
            writer,
        )
    }
}
