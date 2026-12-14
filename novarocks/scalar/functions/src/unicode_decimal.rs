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

//! Decimal digits within a single UTF-16 code unit.

use icu_properties::{CodePointMapData, props::GeneralCategory};

use crate::kernel_control::internal;
use crate::{EvaluationCheckpoints, KernelFailure};

// JDK Long.parseLong uses Character.digit(char), so supplementary Unicode
// digits are rejected. Unicode UAX44 supplies contiguous ascending Nd ranges;
// ICU owns their actual data. No normalization or Rust Unicode trim applies.
pub(crate) fn bmp_decimal_digit(
    ch: char,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<i64>, KernelFailure> {
    bmp_decimal_digit_observed(ch, || work.step())
}

/// Read one BMP decimal digit, observing the ICU property range walk.
pub fn bmp_decimal_digit_observed(
    ch: char,
    mut step: impl FnMut() -> Result<(), KernelFailure>,
) -> Result<Option<i64>, KernelFailure> {
    if ch.is_ascii_digit() {
        return Ok(Some(i64::from(ch as u8 - b'0')));
    }
    if u32::from(ch) > 0xffff {
        return Ok(None);
    }
    let categories = CodePointMapData::<GeneralCategory>::new();
    if categories.get(ch) != GeneralCategory::DecimalNumber {
        return Ok(None);
    }
    for range in categories.iter_ranges_for_value(GeneralCategory::DecimalNumber) {
        step()?;
        if range.contains(&u32::from(ch)) {
            return Ok(Some(i64::from((u32::from(ch) - *range.start()) % 10)));
        }
    }
    Err(internal("Unicode decimal digit has no property range"))
}
