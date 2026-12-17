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

use std::fmt;

/// An opaque 128-bit reference to something outside the memory core.
///
/// The core stores it, reports it in snapshots, and compares it for equality.
/// It never interprets it. Callers use it for the work, attempt, service or
/// resource identity that their own domain owns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ExternalRef {
    high: u64,
    low: u64,
}

impl ExternalRef {
    /// A reference that names nothing; used where an account has no external
    /// identity yet, such as the process root.
    pub const NONE: Self = Self { high: 0, low: 0 };

    /// Builds a reference from two halves.
    pub const fn new(high: u64, low: u64) -> Self {
        Self { high, low }
    }

    /// Builds a reference from a 128-bit value, which is how a UUID-shaped
    /// application identity normally arrives.
    pub const fn from_u128(value: u128) -> Self {
        Self {
            high: (value >> 64) as u64,
            low: value as u64,
        }
    }

    /// Returns the high half.
    pub const fn high(self) -> u64 {
        self.high
    }

    /// Returns the low half.
    pub const fn low(self) -> u64 {
        self.low
    }

    /// Returns the reference as a 128-bit value.
    pub const fn to_u128(self) -> u128 {
        ((self.high as u128) << 64) | self.low as u128
    }

    /// Reports whether this reference names nothing.
    pub const fn is_none(self) -> bool {
        self.high == 0 && self.low == 0
    }
}

impl fmt::Display for ExternalRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_none() {
            f.write_str("external:none")
        } else {
            write!(f, "external:{:016x}{:016x}", self.high, self.low)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn external_ref_round_trips_a_128_bit_identity() {
        let value = 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210u128;
        let reference = ExternalRef::from_u128(value);
        assert_eq!(reference.to_u128(), value);
        assert_eq!(reference.high(), 0x0123_4567_89ab_cdef);
        assert_eq!(reference.low(), 0xfedc_ba98_7654_3210);
        assert!(!reference.is_none());
        assert!(ExternalRef::NONE.is_none());
        assert_eq!(ExternalRef::NONE.to_string(), "external:none");
    }
}
