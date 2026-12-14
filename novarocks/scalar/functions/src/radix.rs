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

//! Signed BIGINT conversion to and from radix text.

use crate::{KernelFailure, kernel_control::internal, unicode_decimal::bmp_decimal_digit_observed};

const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";

/// A base supported by the SQL integer conversion functions.
#[derive(Clone, Copy, Debug)]
pub struct Radix(u32);

impl Radix {
    pub fn new(radix: i64) -> Option<Self> {
        (2..=36).contains(&radix).then_some(Self(radix as u32))
    }

    /// The signed minimum in binary needs 64 digits plus its sign.
    pub fn format(
        self,
        value: i64,
        scratch: &mut [u8; 65],
        mut step: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<&str, KernelFailure> {
        let mut magnitude = value.unsigned_abs();
        let radix = u64::from(self.0);
        let mut start = scratch.len();
        loop {
            step()?;
            start -= 1;
            scratch[start] = DIGITS[(magnitude % radix) as usize];
            magnitude /= radix;
            if magnitude == 0 {
                break;
            }
        }
        if value < 0 {
            start -= 1;
            scratch[start] = b'-';
        }
        std::str::from_utf8(&scratch[start..])
            .map_err(|_| internal("radix conversion emitted invalid ASCII"))
    }

    pub fn parse(
        self,
        value: &str,
        mut step: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Option<i64>, KernelFailure> {
        let (negative, digits) = match value.as_bytes().first() {
            Some(b'-') => (true, &value[1..]),
            Some(b'+') => (false, &value[1..]),
            _ => (false, value),
        };
        if digits.is_empty() {
            return Ok(None);
        }

        // Accumulate a negative number so the signed minimum remains representable.
        let radix = i64::from(self.0);
        let mut result = 0_i64;
        for ch in digits.chars() {
            step()?;
            let digit = match ch {
                'Ａ'..='Ｚ' => Some(i64::from(u32::from(ch) - u32::from('Ａ')) + 10),
                'ａ'..='ｚ' => Some(i64::from(u32::from(ch) - u32::from('ａ')) + 10),
                ch if ch.is_ascii() => ch.to_digit(36).map(i64::from),
                ch => bmp_decimal_digit_observed(ch, &mut step)?,
            };
            let Some(digit) = digit.filter(|digit| *digit < radix) else {
                return Ok(None);
            };
            let Some(next) = result
                .checked_mul(radix)
                .and_then(|num| num.checked_sub(digit))
            else {
                return Ok(None);
            };
            result = next;
        }
        Ok(if negative {
            Some(result)
        } else {
            result.checked_neg()
        })
    }
}
