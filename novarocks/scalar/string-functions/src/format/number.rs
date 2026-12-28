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

//! Numeric coefficients are bounded by the selected SQL type. Precision and
//! width only increase the streamed padding, never a scratch allocation.
use super::{RowFailure, TemporalLocale, output::Output, spec::*};

#[derive(Clone, Copy)]
pub(super) enum Number {
    Integer(i64),
    Real(f32),
    Double(f64),
    Decimal(i128, i8),
}

struct Decimal {
    coefficient: String,
    exponent: i32,
}

impl Decimal {
    fn exact(n: i128, scale: i32) -> Self {
        let coefficient = n.unsigned_abs().to_string();
        Self {
            exponent: coefficient.len() as i32 - 1 - scale,
            coefficient,
        }
    }

    // java.util.Formatter rounds decimal digits half up. The exponent
    // changes when the rounding carry crosses the most significant digit.
    fn round(&mut self, keep: i64) {
        if keep >= self.coefficient.len() as i64 {
            return;
        }
        if keep < 0 {
            self.coefficient = "0".into();
            self.exponent = 0;
            return;
        }
        let keep = keep as usize;
        let up = self.coefficient.as_bytes()[keep] >= b'5';
        self.coefficient.truncate(keep);
        if up {
            while let Some(digit) = self.coefficient.pop() {
                if digit != '9' {
                    self.coefficient.push((digit as u8 + 1) as char);
                    return;
                }
            }
            self.exponent += 1;
            self.coefficient.push('1');
        } else if keep == 0 {
            self.coefficient.push('0');
            self.exponent = 0;
        }
    }

    fn parts(&self, scientific: bool) -> (String, String) {
        let point = if scientific { 1 } else { self.exponent + 1 };
        if point <= 0 {
            return (
                "0".into(),
                "0".repeat((-point) as usize) + &self.coefficient,
            );
        }
        let i = point as usize;
        let (whole, fraction) = self.coefficient.split_at(i.min(self.coefficient.len()));
        (
            whole.to_owned() + &"0".repeat(i - whole.len()),
            fraction.to_owned(),
        )
    }

    fn plain(&self, binary: bool) -> String {
        let sci = if binary {
            !(-3..7).contains(&self.exponent)
        } else {
            self.exponent < -6 || self.exponent >= self.coefficient.len() as i32
        };
        let (mut text, mut fraction) = self.parts(sci);
        if binary && fraction.is_empty() {
            fraction.push('0')
        }
        if !fraction.is_empty() {
            text.push('.');
            text.push_str(&fraction)
        }
        if sci {
            text.push('E');
            if !binary && self.exponent >= 0 {
                text.push('+')
            }
            text.push_str(&self.exponent.to_string());
        }
        text
    }
}

fn binary_decimal(value: f64) -> Decimal {
    let (coefficient, scale) = novarocks_functions::json_value::java_double_decimal(value)
        .expect("finite format argument");
    Decimal::exact(coefficient.into(), scale)
}

fn special(value: f64) -> Option<&'static str> {
    if value.is_nan() {
        Some("NaN")
    } else if value.is_infinite() {
        Some("Infinity")
    } else {
        None
    }
}

impl Number {
    fn widened(self) -> Option<f64> {
        match self {
            Self::Real(v) => Some(f64::from(v)),
            Self::Double(v) => Some(v),
            _ => None,
        }
    }

    fn negative(self) -> bool {
        match self {
            Self::Integer(n) => n < 0,
            Self::Real(v) => v.is_sign_negative() && !v.is_nan(),
            Self::Double(v) => v.is_sign_negative() && !v.is_nan(),
            Self::Decimal(n, _) => n < 0,
        }
    }

    pub fn plain(self) -> String {
        let mut text = match self {
            Self::Integer(n) => return n.to_string(),
            Self::Decimal(n, s) => Decimal::exact(n, s.into()).plain(false),
            Self::Real(n) => special(f64::from(n)).map(str::to_owned).unwrap_or_else(|| {
                let (coefficient, scale) =
                    novarocks_functions::json_value::java_real_decimal(n.abs());
                Decimal::exact(coefficient.into(), scale).plain(true)
            }),
            Self::Double(n) => special(n)
                .map(str::to_owned)
                .unwrap_or_else(|| binary_decimal(n.abs()).plain(true)),
        };
        if self.negative() {
            text.insert(0, '-')
        }
        text
    }

    pub fn render(
        self,
        spec: Spec,
        locale: TemporalLocale,
        out: &mut Output<'_, '_, '_>,
    ) -> Result<(), RowFailure> {
        let mismatch = || {
            super::error(
                out.work,
                spec.start,
                "Conversion does not match argument type",
            )
        };
        let kind = spec.kind.to_ascii_lowercase();
        let french = locale == TemporalLocale::French;
        let mut negative = self.negative();
        let mut radix = "";
        let mut tail = String::new();
        let mut zeros = 0;
        let mut finite = true;
        let mut nan = false;
        let mut core = match (kind, self) {
            (b'd', Self::Integer(n)) => {
                grouped(&n.unsigned_abs().to_string(), spec.has(GROUP), french)
            }
            (b'x' | b'o', Self::Integer(n)) if !spec.has(PLUS | SPACE | PARENS) => {
                negative = false;
                if spec.has(HASH) {
                    radix = if kind == b'x' { "0x" } else { "0" }
                }
                if kind == b'x' {
                    format!("{:x}", n as u64)
                } else {
                    format!("{:o}", n as u64)
                }
            }
            (b'f' | b'e' | b'g' | b'a', number) if !matches!(number, Self::Integer(_)) => {
                let value = number.widened();
                if let Some(text) = value.and_then(special) {
                    finite = false;
                    nan = text == "NaN";
                    text.to_owned()
                } else if kind == b'a' {
                    radix = "0x";
                    let (mantissa, exponent, pad) =
                        hex_float(value.ok_or_else(mismatch)?.abs(), spec.precision);
                    tail = format!("p{exponent}");
                    zeros = pad;
                    mantissa
                } else {
                    let mut digits = match number {
                        Self::Decimal(n, scale) => Decimal::exact(n, scale.into()),
                        _ => binary_decimal(value.ok_or_else(mismatch)?.abs()),
                    };
                    let mut precision = spec.precision.unwrap_or(6);
                    let keep = match kind {
                        b'f' => i64::from(digits.exponent) + 1 + precision as i64,
                        b'g' => precision.max(1) as i64,
                        _ => 1 + precision as i64,
                    };
                    digits.round(keep);
                    let sci = kind == b'e'
                        || (kind == b'g'
                            && (digits.exponent < -4
                                || i64::from(digits.exponent) >= keep
                                || matches!(number,Self::Decimal(0,scale) if scale!=0)));
                    if kind == b'g' {
                        precision =
                            (keep - 1 - if sci { 0 } else { i64::from(digits.exponent) }) as usize
                    }
                    let (whole, mut fraction) = digits.parts(sci);
                    fraction.truncate(precision);
                    zeros = precision - fraction.len();
                    let mut core = grouped(&whole, spec.has(GROUP), french);
                    if precision != 0 || spec.has(HASH) {
                        core.push(if french { ',' } else { '.' });
                        core.push_str(&fraction);
                    }
                    if sci {
                        tail = format!("e{:+03}", digits.exponent)
                    }
                    core
                }
            }
            _ => return Err(mismatch()),
        };
        if spec.kind.is_ascii_uppercase() {
            core.make_ascii_uppercase();
            tail.make_ascii_uppercase();
            if radix == "0x" {
                radix = "0X"
            }
        }
        let (sign, suffix) = if nan {
            ("", "")
        } else if negative && spec.has(PARENS) {
            ("(", ")")
        } else if negative {
            ("-", "")
        } else if spec.has(PLUS) {
            ("+", "")
        } else if spec.has(SPACE) {
            (" ", "")
        } else {
            ("", "")
        };
        let width =
            sign.len() + radix.len() + core.chars().count() + zeros + tail.len() + suffix.len();
        let padding = spec.width.saturating_sub(width);
        let zero = finite && spec.has(ZERO);
        if !zero && !spec.has(LEFT) {
            out.pad(false, padding)?
        }
        out.push(sign)?;
        out.push(radix)?;
        if zero {
            out.pad(true, padding)?
        }
        out.push(&core)?;
        out.pad(true, zeros)?;
        out.push(&tail)?;
        out.push(suffix)?;
        if spec.has(LEFT) {
            out.pad(false, padding)?
        }
        Ok(())
    }
}

fn grouped(whole: &str, group: bool, french: bool) -> String {
    if !group {
        return whole.to_owned();
    }
    let mut result = String::new();
    for (i, c) in whole.char_indices() {
        if i > 0 && (whole.len() - i).is_multiple_of(3) {
            result.push(if french { '\u{202f}' } else { ',' })
        }
        result.push(c);
    }
    result
}

fn hex_float(n: f64, precision: Option<usize>) -> (String, i32, usize) {
    let bits = n.to_bits();
    let upper = (bits >> 52) as i32;
    let mut exponent = if n == 0.0 { 0 } else { upper.max(1) - 1023 };
    let mut significand = bits & ((1u64 << 52) - 1);
    if upper != 0 {
        significand |= 1u64 << 52;
    }
    let precision = precision.map(|p| p.max(1));
    if let Some(p @ 1..=12) = precision {
        if upper == 0 && n != 0.0 {
            let shift = significand.leading_zeros() - 11;
            significand <<= shift;
            exponent -= shift as i32;
        }
        // Round the discarded binary digits to nearest, ties to even.
        let drop = 52 - 4 * p;
        let half = 1u64 << (drop - 1);
        let low = significand & ((1 << drop) - 1);
        let kept = significand >> drop;
        significand = (kept + u64::from(low > half || low == half && kept & 1 != 0)) << drop;
        if significand == 1 << 53 {
            significand >>= 1;
            exponent += 1
        }
    }
    let mut s = format!("{:014x}", significand);
    s.insert(1, '.');
    match precision {
        Some(p) => s.truncate(p.min(13) + 2),
        None => {
            while s.len() > 3 && s.ends_with('0') {
                s.pop();
            }
        }
    }
    (s, exponent, precision.unwrap_or(0).saturating_sub(13))
}
