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

//! Duration grammar from Airlift units 1.13.

use crate::ValueParseFailure;

const DURATION_UNITS: [&str; 7] = ["ns", "us", "ms", "s", "m", "h", "d"];

fn millis_per(unit: &str) -> f64 {
    match unit {
        "ns" => 0.000_001,
        "us" => 0.001,
        "ms" => 1.0,
        "s" => 1_000.0,
        "m" => 60_000.0,
        "h" => 3_600_000.0,
        "d" => 86_400_000.0,
        _ => unreachable!("known duration unit"),
    }
}

/// Parsed value and original unit. Field owners choose their comparison and rounding rules.
#[derive(Clone, Copy, Debug)]
pub struct DurationValue {
    value: f64,
    unit: &'static str,
}

impl DurationValue {
    pub const fn value(self) -> f64 {
        self.value
    }

    pub const fn unit(self) -> &'static str {
        self.unit
    }

    /// Airlift units 1.13 `getValue(MILLISECONDS)`, which also orders durations.
    pub fn millis(self) -> f64 {
        self.value * millis_per(self.unit)
    }

    /// Airlift units 1.13 `succinctNanos`: the largest unit in which the value
    /// is about one or more. Its conversions round, hence the tolerance.
    pub fn succinct(elapsed: std::time::Duration) -> Self {
        let nanos = elapsed.as_nanos() as f64;
        let within = |unit| nanos * (millis_per("ns") / millis_per(unit));
        let unit = DURATION_UNITS
            .into_iter()
            .take_while(|&unit| within(unit) > 0.9999)
            .last()
            .unwrap_or("ns");
        Self {
            value: within(unit),
            unit,
        }
    }

    /// Airlift units 1.13 `roundTo(MILLISECONDS)`, including its signed
    /// long boundary and the valid result of zero milliseconds.
    pub fn round_millis(self) -> Result<u64, ValueParseFailure> {
        let rounded = (self.millis() + 0.5).floor();
        // Long.MAX_VALUE rounds to 2^63 as a double. Java's narrowing
        // conversion accepts equality here and saturates it to Long.MAX_VALUE.
        if rounded > i64::MAX as f64 {
            return Err(ValueParseFailure::Duration);
        }
        Ok(rounded as i64 as u64)
    }

    /// Airlift's display form, in this value's unit.
    pub fn canonical_text(self) -> String {
        let scaled = self.value * 100.0;
        let whole = scaled.floor();
        // Comparing the fraction reproduces Math.round even immediately
        // below a half; adding 0.5 first could round the intermediate value.
        let hundredths = (whole + if scaled - whole >= 0.5 { 1.0 } else { 0.0 }) as i64;
        format!("{}.{:02}{}", hundredths / 100, hundredths % 100, self.unit)
    }
}

pub fn parse_duration(text: &str) -> Result<DurationValue, ValueParseFailure> {
    if !text.is_ascii() {
        return Err(ValueParseFailure::Duration);
    }
    let (value, unit) = fast_duration(text)
        .or_else(|| decimal_duration(text))
        .ok_or(ValueParseFailure::Duration)?;
    Ok(DurationValue { value, unit })
}

fn fast_duration(text: &str) -> Option<(f64, &'static str)> {
    // The fast path only runs when a known unit ends the original input.
    let unit = DURATION_UNITS
        .into_iter()
        .find(|&unit| text.ends_with(unit))?;
    let number = text.strip_suffix(unit)?.trim_matches(|ch| ch <= '\u{20}');
    let number = number.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(number);
    let unsigned = number.strip_prefix(['+', '-']).unwrap_or(number);
    let value = if let Some(hex) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        let magnitude = hexadecimal_double(hex)?;
        if number.starts_with('-') {
            -magnitude
        } else {
            magnitude
        }
    } else {
        number.parse::<f64>().ok()?
    };
    (value.is_finite() && value >= 0.0).then_some((value, unit))
}

fn decimal_duration(text: &str) -> Option<(f64, &'static str)> {
    // Java's default regex character classes use only ASCII whitespace and
    // digits. The fallback does not admit exponent, sign, or type suffix.
    let whitespace = |ch| matches!(ch, ' ' | '\t'..='\r');
    let text = text.trim_matches(whitespace);
    let unit_start = text
        .trim_end_matches(|ch: char| ch.is_ascii_alphabetic())
        .len();
    let (number, unit) = text.split_at(unit_start);
    let number = number.trim_end_matches(whitespace);
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|byte| byte.is_ascii_digit());
    if !number.split_once('.').map_or_else(
        || digits(number),
        |(whole, fraction)| digits(whole) && digits(fraction),
    ) {
        return None;
    }
    let value: f64 = number.parse().ok()?;
    DURATION_UNITS
        .into_iter()
        .find(|&known| known == unit)
        .filter(|_| value.is_finite())
        .map(|unit| (value, unit))
}

fn hexadecimal_double(text: &str) -> Option<f64> {
    let (mantissa, exponent) = text.split_once(['p', 'P'])?;
    let exponent_is_negative = exponent.starts_with('-');
    let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    if exponent.is_empty() {
        return None;
    }
    let mut adjustment = 0i128;
    for byte in exponent.bytes() {
        if !byte.is_ascii_digit() {
            return None;
        }
        adjustment = adjustment
            .saturating_mul(10)
            .saturating_add(i128::from(byte - b'0'));
    }
    if exponent_is_negative {
        adjustment = -adjustment;
    }

    // Retain the leading 53 significant bits, one rounding bit, and whether
    // the rest was nonzero. The exponent is measured from the leading one.
    let mut digits = 0usize;
    let mut decimal_point = None;
    let mut leading = None;
    let mut prefix = 0u64;
    let mut prefix_bits = 0u32;
    let mut sticky = false;
    for byte in mantissa.bytes() {
        if byte == b'.' {
            if decimal_point.replace(digits).is_some() {
                return None;
            }
            continue;
        }
        let nibble = char::from(byte).to_digit(16)?;
        for bit in (0..4).rev() {
            let set = nibble & (1 << bit) != 0;
            if leading.is_none() {
                if !set {
                    continue;
                }
                leading = Some((digits, bit));
            }
            if prefix_bits < 54 {
                prefix = (prefix << 1) | u64::from(set);
                prefix_bits += 1;
            } else {
                sticky |= set;
            }
        }
        digits += 1;
    }
    if digits == 0 {
        return None;
    }
    let Some((digit, bit)) = leading else {
        return Some(0.0);
    };
    let decimal_point = decimal_point.unwrap_or(digits) as i128;
    let exponent =
        adjustment.saturating_add((decimal_point - digit as i128 - 1) * 4 + i128::from(bit));
    if exponent > 1023 {
        return Some(f64::INFINITY);
    }
    if exponent < -1075 {
        return Some(0.0);
    }
    let precision = 53.min(exponent + 1075) as u32;
    let prefix = prefix << (54 - prefix_bits);
    let shift = 54 - precision;
    let halfway = 1 << (shift - 1);
    let remainder = prefix & ((halfway << 1) - 1);
    let retained = prefix >> shift;
    let rounded = retained
        + u64::from(remainder > halfway || (remainder == halfway && (sticky || retained & 1 != 0)));
    if exponent < -1022 {
        return Some(f64::from_bits(rounded));
    }
    // The leading significand bit advances the encoded exponent by one.
    Some(f64::from_bits((((exponent + 1022) as u64) << 52) + rounded))
}
