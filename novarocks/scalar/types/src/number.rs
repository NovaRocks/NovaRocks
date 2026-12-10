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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

use icu_properties::{CodePointMapData, props::GeneralCategory};
use num_bigint::BigUint;

const VERSION: u8 = 1;
const SCALE_BASE: i32 = 1 << 14;
const MIN_SCALE: i32 = -SCALE_BASE;
const MAX_SCALE: i32 = SCALE_BASE - 1;
const SIGN: u16 = 1 << 15;
const PRECISION: usize = 200;
const MARKER_ZERO: i16 = 0;
const MARKER_NAN: i16 = 1;
const MARKER_INFINITY: i16 = 2;

pub const NUMBER_ORDER_KEY_WIDTH: usize = 1 + 2 + PRECISION / 2;

const COEFFICIENT_LIMIT: [u8; 84] = [
    0x01, 0x4e, 0x71, 0x8d, 0x7d, 0x76, 0x25, 0xa2, 0xd9, 0x68, 0x51, 0xf1, 0x58, 0x02, 0xca, 0xc3,
    0xb6, 0x81, 0x41, 0xee, 0x99, 0xb4, 0x44, 0x27, 0x30, 0x68, 0xec, 0x13, 0xdf, 0x24, 0x93, 0x91,
    0xfd, 0xdb, 0xa6, 0x0c, 0x68, 0x4d, 0x45, 0x46, 0x08, 0x9e, 0x87, 0xde, 0x89, 0xb4, 0x3a, 0x6b,
    0xcd, 0x3f, 0x16, 0x93, 0x82, 0x88, 0x75, 0x3c, 0xb9, 0xb2, 0xe1, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NumberError {
    InvalidDecimal,
    ScaleOutOfRange,
    InvalidCarrier,
}

impl fmt::Display for NumberError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidDecimal => "invalid NUMBER decimal",
            Self::ScaleOutOfRange => "NUMBER scale out of range",
            Self::InvalidCarrier => "invalid canonical NUMBER carrier",
        })
    }
}

impl std::error::Error for NumberError {}

/// An owned SQL NUMBER, stored in its canonical value encoding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Number(Vec<u8>);

/// A checked, borrowed SQL NUMBER. SQL NULL is represented by the carrier's
/// validity, never by a NUMBER payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NumberRef<'a> {
    payload: &'a [u8],
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum NumberClass {
    NegativeInfinity,
    Finite,
    PositiveInfinity,
    NaN,
}

impl Number {
    fn from_parts(negative: bool, scale: i16, coefficient: &[u8]) -> Self {
        let scale = (i32::from(scale) + SCALE_BASE) as u16;
        let header = if negative { scale | SIGN } else { scale };
        let mut bytes = Vec::with_capacity(3 + coefficient.len());
        bytes.push(VERSION);
        bytes.extend_from_slice(&header.to_le_bytes());
        bytes.extend_from_slice(coefficient);
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    pub fn as_number_ref(&self) -> NumberRef<'_> {
        NumberRef {
            payload: &self.0[1..],
        }
    }

    /// Parse decimal input with bounded storage and checkpoints on input work.
    pub fn parse_observed<E>(
        input: &str,
        mut step: impl FnMut() -> Result<(), E>,
    ) -> Result<Self, E>
    where
        E: From<NumberError>,
    {
        let input = trim_decimal_input(input, &mut step)?;
        match input {
            "NaN" => return Ok(Self::from_parts(false, MARKER_NAN, &[])),
            "Infinity" | "+Infinity" => {
                return Ok(Self::from_parts(false, MARKER_INFINITY, &[]));
            }
            "-Infinity" => return Ok(Self::from_parts(true, MARKER_INFINITY, &[])),
            _ => {}
        }

        let (negative, significand) = signed(input);
        let mut digits = [b'0'; PRECISION + 1];
        let mut significant = 0_i64;
        let mut last_nonzero = 0_i64;
        let mut fraction = 0_i64;
        let mut seen_dot = false;
        let mut seen_digit = false;
        let mut chars = significand.char_indices();
        let exponent = loop {
            let Some((index, ch)) = chars.next() else {
                break 0;
            };
            step()?;
            match ch {
                '.' if !seen_dot => {
                    seen_dot = true;
                    continue;
                }
                'e' | 'E' if seen_digit => {
                    break parse_exponent(&significand[index + 1..], &mut step)?;
                }
                _ => {}
            }
            let digit = decimal_digit(ch).ok_or(NumberError::InvalidDecimal)?;
            seen_digit = true;
            fraction += i64::from(seen_dot);
            if significant != 0 || digit != 0 {
                if let Some(slot) = digits.get_mut(significant as usize) {
                    *slot += digit;
                }
                significant += 1;
                if digit != 0 {
                    last_nonzero = significant;
                }
            }
        };
        if !seen_digit {
            return Err(NumberError::InvalidDecimal.into());
        }

        let mut scale = i64::from(
            i32::try_from(fraction - i64::from(exponent))
                .map_err(|_| NumberError::ScaleOutOfRange)?,
        );
        if significant == 0 {
            return Ok(Self::from_parts(false, MARKER_ZERO, &[]));
        }
        scale -= significant - last_nonzero;
        let mut length = last_nonzero.min(PRECISION as i64) as usize;
        if last_nonzero > PRECISION as i64 {
            scale -= last_nonzero - PRECISION as i64;
            if digits[PRECISION] >= b'5' {
                for digit in digits[..length].iter_mut().rev() {
                    if *digit != b'9' {
                        *digit += 1;
                        break;
                    }
                    *digit = b'0';
                }
                if digits[0] == b'0' {
                    digits[0] = b'1';
                    scale -= 1;
                }
            }
            while digits[length - 1] == b'0' {
                length -= 1;
                scale -= 1;
            }
        }

        if !(i64::from(MIN_SCALE)..=i64::from(MAX_SCALE)).contains(&scale) {
            return Err(NumberError::ScaleOutOfRange.into());
        }
        let coefficient =
            BigUint::parse_bytes(&digits[..length], 10).ok_or(NumberError::InvalidDecimal)?;
        Ok(Self::from_parts(
            negative,
            scale as i16,
            &coefficient.to_bytes_be(),
        ))
    }
}

impl FromStr for Number {
    type Err = NumberError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        Self::parse_observed(input, || Ok(()))
    }
}

fn trim_decimal_input<'a, E>(
    input: &'a str,
    step: &mut impl FnMut() -> Result<(), E>,
) -> Result<&'a str, E> {
    let bytes = input.as_bytes();
    let mut start = 0;
    while bytes.get(start).is_some_and(|byte| *byte <= b' ') {
        step()?;
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && bytes[end - 1] <= b' ' {
        step()?;
        end -= 1;
    }
    Ok(&input[start..end])
}

fn signed(input: &str) -> (bool, &str) {
    match input.as_bytes().first() {
        Some(b'-') => (true, &input[1..]),
        Some(b'+') => (false, &input[1..]),
        _ => (false, input),
    }
}

fn parse_exponent<E>(input: &str, step: &mut impl FnMut() -> Result<(), E>) -> Result<i32, E>
where
    E: From<NumberError>,
{
    let (negative, digits) = signed(input);
    if digits.is_empty() {
        return Err(NumberError::InvalidDecimal.into());
    }
    let mut value = 0_i32;
    for ch in digits.chars() {
        step()?;
        let digit = i32::from(decimal_digit(ch).ok_or(NumberError::InvalidDecimal)?);
        let digit = if negative { -digit } else { digit };
        value = value
            .checked_mul(10)
            .and_then(|value| value.checked_add(digit))
            .ok_or(NumberError::ScaleOutOfRange)?;
    }
    Ok(value)
}

fn decimal_digit(ch: char) -> Option<u8> {
    if ch.is_ascii_digit() {
        return Some(ch as u8 - b'0');
    }
    // The decimal input grammar operates on individual UTF-16 code units.
    if ch > '\u{ffff}' {
        return None;
    }
    let categories = CodePointMapData::<GeneralCategory>::new();
    if categories.get(ch) != GeneralCategory::DecimalNumber {
        return None;
    }
    categories
        .iter_ranges_for_value(GeneralCategory::DecimalNumber)
        .find(|range| range.contains(&u32::from(ch)))
        .map(|range| ((u32::from(ch) - *range.start()) % 10) as u8)
}

impl<'a> NumberRef<'a> {
    pub fn decode(bytes: &'a [u8]) -> Result<Self, NumberError> {
        let Some((&VERSION, payload)) = bytes.split_first() else {
            return Err(NumberError::InvalidCarrier);
        };
        if !(2..=COEFFICIENT_LIMIT.len() + 2).contains(&payload.len()) {
            return Err(NumberError::InvalidCarrier);
        }
        let value = Self { payload };
        let (negative, scale, coefficient) = value.parts();
        let valid = match coefficient {
            [] => match scale {
                MARKER_ZERO | MARKER_NAN => !negative,
                MARKER_INFINITY => true,
                _ => false,
            },
            [0, ..] => false,
            coefficient => {
                coefficient.len() < COEFFICIENT_LIMIT.len() || coefficient < &COEFFICIENT_LIMIT
            }
        };
        if !valid
            || (!coefficient.is_empty()
                && coefficient.iter().fold(0_u16, |remainder, byte| {
                    ((remainder << 8) | u16::from(*byte)) % 10
                }) == 0)
        {
            return Err(NumberError::InvalidCarrier);
        }
        Ok(value)
    }

    fn parts(self) -> (bool, i16, &'a [u8]) {
        let header = u16::from_le_bytes([self.payload[0], self.payload[1]]);
        let negative = header & SIGN != 0;
        let scale = (i32::from(header & !SIGN) - SCALE_BASE) as i16;
        (negative, scale, &self.payload[2..])
    }

    pub fn class(self) -> NumberClass {
        let (negative, scale, coefficient) = self.parts();
        match (scale, coefficient, negative) {
            (MARKER_NAN, [], _) => NumberClass::NaN,
            (MARKER_INFINITY, [], true) => NumberClass::NegativeInfinity,
            (MARKER_INFINITY, [], false) => NumberClass::PositiveInfinity,
            _ => NumberClass::Finite,
        }
    }

    /// The sign, scale, and unsigned big-endian coefficient of a finite value.
    /// Zero has an empty coefficient.
    pub fn finite_parts(self) -> Option<(bool, i16, &'a [u8])> {
        (self.class() == NumberClass::Finite).then(|| self.parts())
    }

    /// Interoperable input for the NUMBER type's seed-zero XX_HASH_64.
    pub fn xxhash64_input(self) -> &'a [u8] {
        self.payload
    }

    /// Sort-only bytes in numeric order. The exponent is biased and ordered
    /// before the zero-padded decimal digits. Negative finite values reverse
    /// the magnitude order.
    pub fn order_bytes(self) -> [u8; NUMBER_ORDER_KEY_WIDTH] {
        let mut key = [0; NUMBER_ORDER_KEY_WIDTH];
        let (negative, scale, coefficient) = self.parts();
        key[0] = match self.class() {
            NumberClass::NegativeInfinity => return key,
            NumberClass::Finite if coefficient.is_empty() => 2,
            NumberClass::Finite if negative => 1,
            NumberClass::Finite => 3,
            NumberClass::PositiveInfinity => 4,
            NumberClass::NaN => 5,
        };
        if coefficient.is_empty() {
            return key;
        }

        let mut buffer = [0; PRECISION];
        let digits = coefficient_digits(coefficient, &mut buffer);
        let exponent = digits.len() as i32 - 1 - i32::from(scale);
        let biased = (exponent + MAX_SCALE) as u16;
        key[1..3].copy_from_slice(&biased.to_be_bytes());
        for (slot, pair) in key[3..].iter_mut().zip(digits.as_bytes().chunks(2)) {
            *slot = ((pair[0] - b'0') << 4) | (pair.get(1).copied().unwrap_or(b'0') - b'0');
        }
        if negative {
            for byte in &mut key[1..] {
                *byte = !*byte;
            }
        }
        key
    }

    pub fn sql_equal(self, other: Self) -> bool {
        self == other && self.class() != NumberClass::NaN
    }

    pub fn sql_compare(self, other: Self) -> Option<Ordering> {
        if self.class() == NumberClass::NaN || other.class() == NumberClass::NaN {
            return None;
        }
        Some(self.compare(other))
    }

    /// Total ordering for sort. SQL ordered predicates treat NaN separately.
    pub fn compare(self, other: Self) -> Ordering {
        let class = self.class();
        let comparison = class.cmp(&other.class());
        if comparison != Ordering::Equal || class != NumberClass::Finite || self == other {
            return comparison;
        }

        let (negative, scale, coefficient) = self.parts();
        let (other_negative, other_scale, other_coefficient) = other.parts();
        let zero = coefficient.is_empty();
        let other_zero = other_coefficient.is_empty();
        match negative.cmp(&other_negative).reverse() {
            Ordering::Equal => {}
            ordering => return ordering,
        }
        let magnitude = if zero || other_zero {
            zero.cmp(&other_zero).reverse()
        } else if scale == other_scale {
            coefficient
                .len()
                .cmp(&other_coefficient.len())
                .then_with(|| coefficient.cmp(other_coefficient))
        } else {
            let (mut lhs_buffer, mut rhs_buffer) = ([0; PRECISION], [0; PRECISION]);
            let lhs = coefficient_digits(coefficient, &mut lhs_buffer);
            let rhs = coefficient_digits(other_coefficient, &mut rhs_buffer);
            let lhs_position = lhs.len() as i32 - i32::from(scale);
            let rhs_position = rhs.len() as i32 - i32::from(other_scale);
            // Coefficients end in a nonzero digit. A shorter matching prefix
            // has the smaller magnitude when the decimal positions agree.
            lhs_position.cmp(&rhs_position).then_with(|| lhs.cmp(rhs))
        };
        if negative {
            magnitude.reverse()
        } else {
            magnitude
        }
    }
}

// Expansion of a checked, nonzero unsigned big-endian magnitude into
// nine-digit decimal limbs. Each canonical coefficient fits in PRECISION.
fn coefficient_digits<'a>(coefficient: &[u8], digits: &'a mut [u8; PRECISION]) -> &'a str {
    const RADIX: u64 = 1_000_000_000;
    const DIGITS_PER_LIMB: usize = 9;
    let mut limbs = [0u32; PRECISION.div_ceil(DIGITS_PER_LIMB)];
    let mut used = 1;
    for &byte in coefficient {
        let mut carry = u64::from(byte);
        for limb in &mut limbs[..used] {
            let next = (u64::from(*limb) << 8) + carry;
            *limb = (next % RADIX) as u32;
            carry = next / RADIX;
        }
        if carry != 0 {
            limbs[used] = carry as u32;
            used += 1;
        }
    }

    let (last, lower) = limbs[..used].split_last().expect("positive coefficient");
    let mut at = PRECISION;
    for mut limb in lower.iter().copied() {
        for _ in 0..DIGITS_PER_LIMB {
            at -= 1;
            digits[at] = b'0' + (limb % 10) as u8;
            limb /= 10;
        }
    }
    let mut last = *last;
    while last != 0 {
        at -= 1;
        digits[at] = b'0' + (last % 10) as u8;
        last /= 10;
    }
    std::str::from_utf8(&digits[at..]).expect("coefficient decimal digits are ASCII")
}

impl fmt::Display for NumberRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.class() {
            NumberClass::NegativeInfinity => return f.write_str("-Infinity"),
            NumberClass::PositiveInfinity => return f.write_str("+Infinity"),
            NumberClass::NaN => return f.write_str("NaN"),
            NumberClass::Finite => {}
        }
        let (negative, scale, coefficient) = self.parts();
        if coefficient.is_empty() {
            return f.write_str("0");
        }
        if negative {
            f.write_str("-")?;
        }
        let mut buffer = [0; PRECISION];
        let digits = coefficient_digits(coefficient, &mut buffer);
        if scale == 0 {
            return f.write_str(digits);
        }
        let point = digits.len() as i32 - i32::from(scale);
        let exponent = point - 1;
        if scale > 0 && exponent >= -6 {
            if point > 0 {
                let (integer, fraction) = digits.split_at(point as usize);
                return write!(f, "{integer}.{fraction}");
            }
            f.write_str("0.")?;
            for _ in point..0 {
                f.write_str("0")?;
            }
            return f.write_str(digits);
        }
        let (first, rest) = digits.split_at(1);
        f.write_str(first)?;
        if !rest.is_empty() {
            write!(f, ".{rest}")?;
        }
        write!(f, "E{exponent:+}")
    }
}

impl fmt::Display for Number {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_number_ref().fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_finite_and_special_values_to_pinned_hash_inputs() {
        for (input, text, payload) in [
            ("-0e999", "0", &b"\x00\x40"[..]),
            ("1.00", "1", &b"\x00\x40\x01"[..]),
            ("-1.25", "-1.25", &b"\x02\xc0\x7d"[..]),
            ("128", "128", &b"\x00\x40\x80"[..]),
            ("1e16384", "1E+16384", &b"\x00\x00\x01"[..]),
            ("10e-16384", "1E-16383", &b"\xff\x7f\x01"[..]),
            ("-Infinity", "-Infinity", &b"\x02\xc0"[..]),
            ("Infinity", "+Infinity", &b"\x02\x40"[..]),
            (" NaN ", "NaN", &b"\x01\x40"[..]),
        ] {
            let value = input.parse::<Number>().unwrap();
            let borrowed = NumberRef::decode(value.as_bytes()).unwrap();
            assert_eq!(borrowed.xxhash64_input(), payload, "{input}");
            assert_eq!(borrowed.to_string(), text, "{input}");
        }
    }

    #[test]
    fn rounds_half_up_and_validates_final_scale() {
        let prefix = format!("1{}3", "2".repeat(198));
        let retained_prefix = &prefix[..prefix.len() - 1];
        for (input, expected) in [
            (format!("{prefix}4"), format!("{prefix}0")),
            (format!("{prefix}5"), format!("{retained_prefix}40")),
            (format!("-{prefix}5"), format!("-{retained_prefix}40")),
            (format!("{}5", "9".repeat(200)), "1e201".into()),
            (
                format!("{prefix}5e-16384"),
                format!("{retained_prefix}4e-16383"),
            ),
        ] {
            let number = input.parse::<Number>().unwrap();
            assert_eq!(number, expected.parse::<Number>().unwrap());
            assert_eq!(
                NumberRef::decode(number.as_bytes()).unwrap(),
                number.as_number_ref()
            );
        }

        for input in ["1e16385", "1e-16384", "10e16384", "1e9999999999"] {
            assert_eq!(input.parse::<Number>(), Err(NumberError::ScaleOutOfRange));
        }
    }

    #[test]
    fn checks_version_special_markers_and_canonical_magnitude() {
        for invalid in [
            &b""[..],
            &b"\0\0\x40"[..],
            &b"\x01\x00"[..],
            &b"\x01\x00\xc0"[..],
            &b"\x01\x01\xc0"[..],
            &b"\x01\x03\x40"[..],
            &b"\x01\x00\x40\x00\x80"[..],
            &b"\x01\x00\x40\x14"[..],
        ] {
            assert_eq!(NumberRef::decode(invalid), Err(NumberError::InvalidCarrier));
        }

        let mut too_large = b"\x01\x00\x40".to_vec();
        let mut coefficient = COEFFICIENT_LIMIT;
        *coefficient.last_mut().unwrap() += 1;
        too_large.extend_from_slice(&coefficient);
        assert_eq!(
            NumberRef::decode(&too_large),
            Err(NumberError::InvalidCarrier)
        );
    }

    #[test]
    fn numeric_order_uses_scale_and_sign_with_nan_last() {
        let sorted = [
            "-Infinity",
            "-1e16384",
            "-1200.001",
            "-1200",
            "-10",
            "-2",
            "-0.01",
            "0",
            "1e-16383",
            "0.001",
            "0.1",
            "0.12",
            "1.05",
            "1.2",
            "2",
            "10",
            "Infinity",
            "NaN",
        ]
        .map(|text| text.parse::<Number>().unwrap());
        for pair in sorted.windows(2) {
            let a = pair[0].as_number_ref();
            let b = pair[1].as_number_ref();
            assert_eq!(a.compare(b), Ordering::Less, "{a} < {b}");
            assert_eq!(b.compare(a), Ordering::Greater);
            assert!(a.order_bytes() < b.order_bytes(), "{a} < {b}");
        }
    }

    #[test]
    fn nan_has_identity_and_sort_order_without_sql_equality() {
        let nan = "NaN".parse::<Number>().unwrap();
        let infinity = "Infinity".parse::<Number>().unwrap();
        let nan = nan.as_number_ref();
        let infinity = infinity.as_number_ref();
        assert_eq!(nan, nan);
        assert!(!nan.sql_equal(nan));
        assert_eq!(nan.compare(infinity), Ordering::Greater);
        assert_eq!(nan.sql_compare(infinity), None);
        assert_eq!(infinity.sql_compare(nan), None);
        assert_eq!(nan.sql_compare(nan), None);
    }

    #[test]
    fn decimal_text_respects_the_input_grammar() {
        for (input, expected) in [
            ("١٢.٥", "12.5"),
            ("+01.2300", "1.23"),
            ("\t.25\n", "0.25"),
            ("1e-6", "0.000001"),
            ("1e-7", "1E-7"),
            ("-١٢٠٠", "-1.2E+3"),
        ] {
            assert_eq!(input.parse::<Number>().unwrap().to_string(), expected);
        }

        for input in ["", "+", "1..2", "1e", "1e-", "1_000", "nan", "𐒠", "\u{a0}1"] {
            assert_eq!(input.parse::<Number>(), Err(NumberError::InvalidDecimal));
        }
    }
}
