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

//! Trino 484 VariantHashing folds semantic tags and canonical values, not
//! the serialized dictionary or offsets. Reuse the iterative key traversal.
use super::{EXACT_DOUBLE_BOUND, Item, KeyCursor};
use crate::{
    KernelFailure,
    trino_hash::{HashOperation, hash_bytes},
};
use allocator_api2::alloc::Allocator;
use novarocks_value_arrays::{
    ValueFailure,
    control::Work,
    variant::{Primitive, VariantRef},
};

struct Hash {
    state: u64,
    length: u64,
}

impl Hash {
    fn add(&mut self, value: u64, bytes: u64) {
        self.length = self.length.wrapping_add(bytes);
        self.state ^= HashOperation::HashCode.long(value as i64);
        self.state = self
            .state
            .rotate_left(27)
            .wrapping_mul(0x9e37_79b1_85eb_ca87)
            .wrapping_add(0x85eb_ca77_c2b2_ae63);
    }
    fn word(&mut self, value: i64) {
        self.add(value as u64, 8);
    }
    fn bytes(
        &mut self,
        b: &[u8],
        work: &mut Work<'_, KernelFailure>,
    ) -> Result<(), ValueFailure<KernelFailure>> {
        let hash = hash_bytes(b, work).map_err(ValueFailure::Caller)?;
        self.add(hash, b.len() as u64);
        Ok(())
    }
    fn decimal(&mut self, mut n: i128, mut scale: u8) {
        self.word(2);
        self.word(0);
        while scale > 0 && n % 10 == 0 {
            n /= 10;
            scale -= 1;
        }
        if scale > 0 {
            self.word(i64::from(scale));
        }
        if i64::try_from(n).is_err() {
            self.word((n >> 64) as i64);
        }
        self.word(n as i64);
    }
    fn float(&mut self, v: f64) {
        if let Some((n, scale)) = exact_decimal(v) {
            self.decimal(n, scale);
            return;
        }
        self.word(2);
        if v.is_nan() {
            self.word(4);
        } else if v.is_infinite() {
            self.word(if v.is_sign_positive() { 2 } else { 3 });
        } else {
            self.word(1);
            self.word(v.to_bits() as i64);
        }
    }
    fn timestamp(&mut self, tag: i64, raw: i64, nanos: bool) {
        self.word(tag);
        if nanos && raw % 1000 != 0 {
            self.word(1);
            self.word(raw);
        } else {
            self.word(0);
            self.word(if nanos { raw / 1000 } else { raw });
        }
    }
    fn finish(self) -> u64 {
        let mut h = self.state.wrapping_add(self.length);
        h = (h ^ (h >> 33)).wrapping_mul(0xc2b2_ae3d_27d4_eb4f);
        h = (h ^ (h >> 29)).wrapping_mul(0x1656_67b1_9e37_79f9);
        h ^ (h >> 32)
    }
}

// Strip powers of two before converting the remaining binary scale. Values
// outside Variant's exact decimal domain keep the original double bits.
fn exact_decimal(v: f64) -> Option<(i128, u8)> {
    if v == 0.0 {
        return Some((0, 0));
    }
    if !v.is_finite() || v.abs() >= EXACT_DOUBLE_BOUND {
        return None;
    }
    let bits = v.to_bits();
    let exp = ((bits >> 52) & 0x7ff) as i32;
    if exp == 0 {
        return None;
    }
    let m = (bits & ((1 << 52) - 1)) | (1 << 52);
    let shift = m.trailing_zeros();
    let power = exp - 1075 + shift as i32;
    let n = i128::from(m >> shift);
    let n = if v.is_sign_negative() { -n } else { n };
    if power >= 0 {
        return Some((n.checked_shl(power as u32)?, 0));
    }
    let scale = (-power) as u32;
    if scale > 38 {
        return None;
    }
    Some((n.checked_mul(5i128.checked_pow(scale)?)?, scale as u8))
}

pub(crate) fn probe_hash<A: Allocator + Clone>(
    value: VariantRef<'_>,
    allocator: &A,
    work: &mut Work<'_, KernelFailure>,
) -> Result<u64, ValueFailure<KernelFailure>> {
    let mut cursor = KeyCursor::new(value, allocator.clone());
    let mut h = Hash {
        state: 0x27d4_eb2f_1656_67c5,
        length: 0,
    };
    while let Some(item) = cursor.next_item(work)? {
        use Primitive::*;
        match item {
            Item::Field(key) => h.bytes(key, work)?,
            Item::Container { object, len } => {
                h.word(if object { 12 } else { 13 });
                h.word(len as i64);
            }
            Item::Scalar(value) => match value {
                Null => {
                    h.word(0);
                    h.word(0);
                }
                Boolean(v) => {
                    h.word(1);
                    h.word(if v { 1 } else { 2 });
                }
                Int8(n) => h.decimal(n.into(), 0),
                Int16(n) => h.decimal(n.into(), 0),
                Int32(n) => h.decimal(n.into(), 0),
                Int64(n) => h.decimal(n.into(), 0),
                Decimal4(n, s) => h.decimal(n.into(), s),
                Decimal8(n, s) => h.decimal(n.into(), s),
                Decimal16(n, s) => h.decimal(n, s),
                Float(v) => h.float(v.into()),
                Double(v) => h.float(v),
                Date(n) => {
                    h.word(5);
                    h.word(n.into());
                }
                TimeMicros(n) => {
                    h.word(6);
                    h.word(n);
                }
                TimestampUtcMicros(n) => h.timestamp(7, n, false),
                TimestampUtcNanos(n) => h.timestamp(7, n, true),
                TimestampLocalMicros(n) => h.timestamp(8, n, false),
                TimestampLocalNanos(n) => h.timestamp(8, n, true),
                Binary(b) => {
                    h.word(9);
                    h.bytes(b, work)?;
                }
                String(b) => {
                    super::validate_text(b, work)?;
                    h.word(10);
                    h.bytes(b, work)?;
                }
                Uuid(b) => {
                    h.word(11);
                    h.bytes(&b, work)?;
                }
            },
        }
    }
    Ok(h.finish())
}
