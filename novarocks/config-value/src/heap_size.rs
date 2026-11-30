// SPDX-License-Identifier: Apache-2.0

use std::fmt;

use crate::{DataSizeParseFailure, data_size::bmp_decimal_digit, parse_data_size};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HeapSize {
    Absolute(u64),
    Percent(HeapPercent),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeapSizeParseFailure {
    DataSize(DataSizeParseFailure),
    InvalidPercent,
    PercentOutOfRange,
}

/// Exact decimal percentage in (0, 100]. The caller supplies the applicable byte basis.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeapPercent {
    digits: Box<str>,
    decimal_point: i64,
}

impl HeapPercent {
    /// Multiply by the supplied basis and round down to whole bytes.
    pub fn bytes_floor(&self, basis_bytes: u64) -> u64 {
        if self.decimal_point == 3 {
            // The only accepted three-digit percentage is 100.
            return basis_bytes;
        }

        // Two decimal positions account for dividing by 100. After that shift,
        // percentages below 100% have no whole part. Fold the product's carry
        // from the least significant digit, discarding only fractional bytes.
        let implicit_zeros = 2 - self.decimal_point;
        if implicit_zeros >= 20 {
            // Even u64::MAX has fewer than 10^20 bytes.
            return 0;
        }
        let basis = u128::from(basis_bytes);
        let scaled = self.digits.bytes().rev().fold(0, |carry, digit| {
            (u128::from(digit - b'0') * basis + carry) / 10
        });
        (scaled / 10_u128.pow(implicit_zeros as u32)) as u64
    }
}

impl fmt::Display for HeapPercent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.decimal_point < 0 {
            // A bounded representation even when the input used a very small exponent.
            let exponent = self.decimal_point - self.digits.len() as i64;
            return write!(f, "{}e{exponent}%", self.digits);
        }
        let point = self.decimal_point as usize;
        if point == 0 {
            write!(f, "0.{}%", self.digits)
        } else if point < self.digits.len() {
            let (whole, fractional) = self.digits.split_at(point);
            write!(f, "{whole}.{fractional}%")
        } else {
            let zeros = point - self.digits.len();
            write!(f, "{}{padding:0>zeros$}%", self.digits, padding = "")
        }
    }
}

/// Parse Trino 484's heap-size expression. Field owners choose the byte basis and bounds.
pub fn parse_heap_size(text: &str) -> Result<HeapSize, HeapSizeParseFailure> {
    if let Some(percent) = text.strip_suffix('%') {
        return parse_percent(percent.trim_matches(|ch| ch <= '\u{20}')).map(HeapSize::Percent);
    }
    parse_data_size(text)
        .map(HeapSize::Absolute)
        .map_err(HeapSizeParseFailure::DataSize)
}

fn parse_percent(text: &str) -> Result<HeapPercent, HeapSizeParseFailure> {
    use HeapSizeParseFailure::{InvalidPercent, PercentOutOfRange};

    let (unsigned, negative) = strip_sign(text);
    let (significand, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((digits, exponent)) => (digits, parse_exponent(exponent).ok_or(InvalidPercent)?),
        None => (unsigned, 0),
    };

    let mut digits = String::new();
    let mut point = None;
    for ch in significand.chars() {
        if ch == '.' {
            if point.replace(digits.len()).is_some() {
                return Err(InvalidPercent);
            }
        } else {
            let digit = bmp_decimal_digit(ch).ok_or(InvalidPercent)?;
            digits.push(char::from(b'0' + digit));
        }
    }
    if digits.is_empty() {
        return Err(InvalidPercent);
    }

    // BigDecimal requires the scale (fractional digits minus exponent) to fit an int.
    let fractional_digits = digits.len() - point.unwrap_or(digits.len());
    let scale = i32::try_from(fractional_digits as i64 - i64::from(exponent))
        .map_err(|_| InvalidPercent)?;
    let digits = digits.trim_start_matches('0');
    let decimal_point = digits.len() as i64 - i64::from(scale);
    let digits = digits.trim_end_matches('0');
    if negative || digits.is_empty() || decimal_point > 3 || (decimal_point == 3 && digits != "1") {
        return Err(PercentOutOfRange);
    }
    Ok(HeapPercent {
        digits: digits.into(),
        decimal_point,
    })
}

fn strip_sign(text: &str) -> (&str, bool) {
    (
        text.strip_prefix(['+', '-']).unwrap_or(text),
        text.starts_with('-'),
    )
}

fn parse_exponent(exponent: &str) -> Option<i32> {
    let (digits, negative) = strip_sign(exponent);
    if digits.is_empty() {
        return None;
    }
    digits.chars().try_fold(0_i32, |value, ch| {
        let digit = i32::from(bmp_decimal_digit(ch)?);
        value
            .checked_mul(10)?
            .checked_add(if negative { -digit } else { digit })
    })
}
