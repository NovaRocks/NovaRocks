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

//! The binary protocol carries DECIMAL as ASCII. Discarded digits can
//! exceed i128, even when the rounded coefficient fits.
use super::{Error, invalid};

pub(super) fn coefficient(text: &str, precision: u8, scale: u8, mode: &str) -> Result<i128, Error> {
    let negative = text.starts_with('-');
    let magnitude = text.strip_prefix('-').unwrap_or(text);
    let (whole, fractional) = magnitude.split_once('.').unwrap_or((magnitude, ""));
    if whole.is_empty()
        || !whole
            .bytes()
            .chain(fractional.bytes())
            .all(|d| d.is_ascii_digit())
    {
        return Err(invalid("Invalid MySQL decimal"));
    }
    let scale = usize::from(scale);
    let (retained, tail) = fractional.split_at(scale.min(fractional.len()));
    let mut n = 0i128;
    let overflow = || invalid("MySQL decimal overflow");
    for d in whole
        .bytes()
        .chain(retained.bytes().chain(std::iter::repeat(b'0')).take(scale))
    {
        n = n
            .checked_mul(10)
            .and_then(|n| n.checked_add(i128::from(d - b'0')))
            .ok_or_else(overflow)?;
    }
    if tail.bytes().any(|d| d != b'0') {
        let half = tail.as_bytes()[0] == b'5' && tail[1..].bytes().all(|d| d == b'0');
        let more = tail.as_bytes()[0] >= b'5' && !half;
        let increment = match mode {
            "HALF_UP" => more || half,
            "HALF_DOWN" => more,
            "HALF_EVEN" => more || (half && n % 2 == 1),
            "UP" => true,
            "DOWN" => false,
            "CEILING" => !negative,
            "FLOOR" => negative,
            "UNNECESSARY" => return Err(invalid("MySQL decimal rounding necessary")),
            _ => return Err(invalid("Unknown MySQL decimal rounding mode")),
        };
        if increment {
            n = n.checked_add(1).ok_or_else(overflow)?;
        }
    }
    if n >= 10i128.checked_pow(precision.into()).ok_or_else(overflow)? {
        return Err(overflow());
    }
    Ok(if negative { -n } else { n })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn round_before_checking_the_target_precision() {
        for (mode, positive, negative) in [
            ("HALF_UP", 13, -13),
            ("HALF_DOWN", 12, -12),
            ("HALF_EVEN", 12, -12),
            ("UP", 13, -13),
            ("DOWN", 12, -12),
            ("CEILING", 13, -12),
            ("FLOOR", 12, -13),
        ] {
            assert_eq!(coefficient("12.500", 38, 0, mode).unwrap(), positive);
            assert_eq!(coefficient("-12.500", 38, 0, mode).unwrap(), negative);
        }
        assert_eq!(coefficient("13.50", 38, 0, "HALF_EVEN").unwrap(), 14);
        assert_eq!(coefficient("12.01", 38, 0, "HALF_UP").unwrap(), 12);
        assert!(coefficient("12.01", 38, 0, "UNNECESSARY").is_err());
        assert_eq!(coefficient("-0.000", 38, 2, "UNNECESSARY").unwrap(), 0);
        assert!(coefficient("99.9995", 5, 3, "HALF_UP").is_err());
        let large = format!("{}.{}", "9".repeat(38), "9".repeat(27));
        assert_eq!(
            coefficient(&large, 38, 0, "DOWN").unwrap(),
            10i128.pow(38) - 1
        );
        assert!(coefficient(&large, 38, 0, "UP").is_err());
    }
}
