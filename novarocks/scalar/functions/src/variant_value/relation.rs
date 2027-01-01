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

//! Canonical Variant key events for equality, routing, and exact DISTINCT.
//! The event sequence depends on semantic values and lexical object fields.
//! Traversal uses caller-owned allocation and advances one selected child at
//! a time, including for collections deep enough to exceed the Rust stack.

use allocator_api2::{alloc::Allocator, vec::Vec};
use novarocks_value_arrays::{
    ValueError, ValueFailure,
    control::Work,
    hash_eq::ByteHashAlgorithm,
    variant::{Collection, Dictionary, Primitive, Value, ValueKind, VariantError, VariantRef},
};

pub use novarocks_value_arrays::hash_eq::KeyHash;

pub fn equal_in<A: Allocator + Clone, E>(
    left: VariantRef<'_>,
    right: VariantRef<'_>,
    allocator: &A,
    work: &mut Work<'_, E>,
) -> Result<bool, ValueFailure<E>> {
    let mut left = KeyCursor::new(left, allocator.clone());
    let mut right = KeyCursor::new(right, allocator.clone());
    loop {
        match (left.next(work)?, right.next(work)?) {
            (None, None) => return Ok(true),
            (Some(left), Some(right)) if left.equal(right, work)? => (),
            _ => return Ok(false),
        }
    }
}

pub fn hash_in<A: Allocator + Clone, E>(
    value: VariantRef<'_>,
    algorithm: ByteHashAlgorithm,
    allocator: &A,
    work: &mut Work<'_, E>,
) -> Result<KeyHash, ValueFailure<E>> {
    let mut state = algorithm.seed();
    let matchable = write_key_in(value, allocator, work, |part| {
        let continued = match algorithm {
            ByteHashAlgorithm::Fnv1a64 { .. } => ByteHashAlgorithm::Fnv1a64 { seed: state },
            ByteHashAlgorithm::Crc32 { .. } => ByteHashAlgorithm::Crc32 { seed: state as u32 },
        };
        state = continued.hash_bytes(part);
        Ok(())
    })?;
    Ok(KeyHash {
        hash: state,
        matchable,
    })
}

/// Emit one unique key for a matchable value. The destination owns retained
/// memory. An unmatchable key may be emitted in the same stream so callers
/// can reuse the work for hashing, but must never be used to merge rows.
pub fn write_key_in<A: Allocator + Clone, E>(
    value: VariantRef<'_>,
    allocator: &A,
    work: &mut Work<'_, E>,
    mut emit: impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<bool, ValueFailure<E>> {
    write_key_parts_in(value, allocator, work, &mut |part| {
        emit(part).map_err(ValueFailure::Caller)
    })
}

/// Variant-leaf adapter for the complete declared key writer.
pub fn write_key_parts_in<A: Allocator + Clone, E>(
    value: VariantRef<'_>,
    allocator: &A,
    work: &mut Work<'_, E>,
    emit: &mut novarocks_value_arrays::hash_eq::KeyWriter<'_, E>,
) -> Result<bool, ValueFailure<E>> {
    let mut cursor = KeyCursor::new(value, allocator.clone());
    let mut matchable = true;
    while let Some(part) = cursor.next(work)? {
        match part {
            Part::Word(word) => emit(word.bytes())?,
            Part::NaN => {
                matchable = false;
                emit(&[NAN])?;
            }
            Part::Bytes(tag, bytes) => {
                let length = Word::new(tag, &(bytes.len() as u64).to_le_bytes());
                emit(length.bytes())?;
                for block in bytes.chunks(BYTE_STEP) {
                    work(block.len()).map_err(ValueFailure::Caller)?;
                    emit(block)?;
                }
            }
        }
    }
    Ok(matchable)
}

const BYTE_STEP: usize = 16 * 1024;
const ARRAY: u8 = 1;
const OBJECT: u8 = 2;
const FIELD: u8 = 3;
const NULL: u8 = 4;
const BOOLEAN: u8 = 5;
const NUMBER: u8 = 6;
const POS_INFINITY: u8 = 7;
const NEG_INFINITY: u8 = 8;
const NAN: u8 = 9;
const STRING: u8 = 10;
const BINARY: u8 = 11;
const DATE: u8 = 12;
const TIME: u8 = 13;
const UTC_TIMESTAMP: u8 = 14;
const LOCAL_TIMESTAMP: u8 = 15;
const UUID: u8 = 16;
const LARGE_DOUBLE: u8 = 17;

/// Trino compares a floating point value with exact numbers only below this
/// magnitude. A larger one equals nothing but the same floating point value.
const EXACT_DOUBLE_BOUND: f64 = 1e38;

#[derive(Clone, Copy)]
struct Word {
    data: [u8; 21],
    len: usize,
}

impl Word {
    fn new(tag: u8, payload: &[u8]) -> Self {
        let mut data = [0; 21];
        data[0] = tag;
        data[1..1 + payload.len()].copy_from_slice(payload);
        Self {
            data,
            len: payload.len() + 1,
        }
    }

    fn bytes(&self) -> &[u8] {
        &self.data[..self.len]
    }
}

#[derive(Clone, Copy)]
enum Part<'a> {
    Word(Word),
    Bytes(u8, &'a [u8]),
    NaN,
}

impl Part<'_> {
    fn equal<E>(self, other: Self, work: &mut Work<'_, E>) -> Result<bool, ValueFailure<E>> {
        match (self, other) {
            (Self::Word(a), Self::Word(b)) => Ok(a.bytes() == b.bytes()),
            (Self::Bytes(a_tag, a), Self::Bytes(b_tag, b))
                if a_tag == b_tag && a.len() == b.len() =>
            {
                for (a, b) in a.chunks(BYTE_STEP).zip(b.chunks(BYTE_STEP)) {
                    work(a.len()).map_err(ValueFailure::Caller)?;
                    if a != b {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }
}

mod probe;
pub(crate) use probe::probe_hash;

enum Item<'a> {
    Scalar(Primitive<'a>),
    Field(&'a [u8]),
    Container { object: bool, len: usize },
}

struct Frame<'a> {
    collection: Collection<'a>,
    index: usize,
    object: bool,
    field_pending: bool,
}

struct KeyCursor<'a, A: Allocator> {
    dictionary: Dictionary<'a>,
    initial: Option<Value<'a>>,
    frames: Vec<Frame<'a>, A>,
}

impl<'a, A: Allocator> KeyCursor<'a, A> {
    fn new(value: VariantRef<'a>, allocator: A) -> Self {
        Self {
            dictionary: value.dictionary(),
            initial: Some(value.value()),
            frames: Vec::new_in(allocator),
        }
    }

    fn next<E>(&mut self, work: &mut Work<'_, E>) -> Result<Option<Part<'a>>, ValueFailure<E>> {
        Ok(match self.next_item(work)? {
            Some(Item::Scalar(value)) => Some(primitive(value, work)?),
            Some(Item::Field(name)) => Some(Part::Bytes(FIELD, name)),
            Some(Item::Container { object, len }) => Some(Part::Word(Word::new(
                if object { OBJECT } else { ARRAY },
                &(len as u64).to_le_bytes(),
            ))),
            None => None,
        })
    }
    fn next_item<E>(
        &mut self,
        work: &mut Work<'_, E>,
    ) -> Result<Option<Item<'a>>, ValueFailure<E>> {
        work(1).map_err(ValueFailure::Caller)?;
        if let Some(value) = self.initial.take() {
            return self.start(value, work).map(Some);
        }
        while let Some(frame) = self.frames.last_mut() {
            if frame.index == frame.collection.len() {
                self.frames.pop();
                work(1).map_err(ValueFailure::Caller)?;
                continue;
            }
            if frame.field_pending {
                frame.field_pending = false;
                let id = frame
                    .collection
                    .field_id(frame.index)
                    .map_err(ValueError::Variant)?;
                let name = self.dictionary.key_bytes(id).map_err(ValueError::Variant)?;
                validate_text(name, work)?;
                return Ok(Some(Item::Field(name)));
            }
            let child = frame
                .collection
                .child(frame.index)
                .map_err(ValueError::Variant)?
                .ok_or(ValueError::Variant(VariantError::Invalid(
                    "missing collection entry",
                )))?;
            frame.index += 1;
            frame.field_pending = frame.object;
            return self.start(child, work).map(Some);
        }
        Ok(None)
    }

    fn start<E>(
        &mut self,
        value: Value<'a>,
        work: &mut Work<'_, E>,
    ) -> Result<Item<'a>, ValueFailure<E>> {
        let (collection, object) = match value.kind() {
            ValueKind::Primitive(value) => return Ok(Item::Scalar(value)),
            ValueKind::Object(collection) => (collection, true),
            ValueKind::Array(collection) => (collection, false),
        };
        if !collection.is_empty() {
            if self.frames.len() == self.frames.capacity() {
                let requested = (self.frames.len() + 1).saturating_mul(size_of::<Frame<'_>>());
                work(1).map_err(ValueFailure::Caller)?;
                self.frames
                    .try_reserve(1)
                    .map_err(|source| ValueError::Allocator { requested, source })?;
            }
            self.frames.push(Frame {
                collection,
                index: 0,
                object,
                field_pending: object,
            });
        }
        Ok(Item::Container {
            object,
            len: collection.len(),
        })
    }
}

fn validate_text<E>(mut bytes: &[u8], work: &mut Work<'_, E>) -> Result<(), ValueFailure<E>> {
    while !bytes.is_empty() {
        let width = bytes.len().min(BYTE_STEP);
        work(width).map_err(ValueFailure::Caller)?;
        let consumed = match std::str::from_utf8(&bytes[..width]) {
            Ok(_) => width,
            Err(error) if error.error_len().is_none() && width < bytes.len() => error.valid_up_to(),
            Err(error) => return Err(ValueError::Variant(VariantError::Utf8(error)).into()),
        };
        bytes = &bytes[consumed..];
    }
    Ok(())
}

fn primitive<'a, E>(
    value: Primitive<'a>,
    work: &mut Work<'_, E>,
) -> Result<Part<'a>, ValueFailure<E>> {
    use Primitive::*;
    let word = match value {
        Null => Word::new(NULL, &[]),
        Boolean(value) => Word::new(BOOLEAN, &[u8::from(value)]),
        Int8(value) => exact(value.into(), 0),
        Int16(value) => exact(value.into(), 0),
        Int32(value) => exact(value.into(), 0),
        Int64(value) => exact(value.into(), 0),
        Decimal4(value, scale) => exact(value.into(), scale),
        Decimal8(value, scale) => exact(value.into(), scale),
        Decimal16(value, scale) => exact(value, scale),
        Float(value) => return Ok(floating(value.into())),
        Double(value) => return Ok(floating(value)),
        Date(value) => Word::new(DATE, &value.to_le_bytes()),
        TimeMicros(value) => Word::new(TIME, &value.to_le_bytes()),
        TimestampUtcMicros(value) => timestamp(UTC_TIMESTAMP, value, 1000),
        TimestampLocalMicros(value) => timestamp(LOCAL_TIMESTAMP, value, 1000),
        TimestampUtcNanos(value) => timestamp(UTC_TIMESTAMP, value, 1),
        TimestampLocalNanos(value) => timestamp(LOCAL_TIMESTAMP, value, 1),
        String(bytes) => {
            validate_text(bytes, work)?;
            return Ok(Part::Bytes(STRING, bytes));
        }
        Binary(bytes) => return Ok(Part::Bytes(BINARY, bytes)),
        Uuid(bytes) => Word::new(UUID, &bytes),
    };
    Ok(Part::Word(word))
}

fn timestamp(tag: u8, raw: i64, nanos_per_tick: i128) -> Word {
    Word::new(tag, &(i128::from(raw) * nanos_per_tick).to_le_bytes())
}

fn exact(coefficient: i128, scale: u8) -> Word {
    let power = -i16::from(scale);
    normalized(coefficient, power, power)
}

fn floating(value: f64) -> Part<'static> {
    if value.is_nan() {
        return Part::NaN;
    }
    if value.is_infinite() {
        let tag = if value.is_sign_negative() {
            NEG_INFINITY
        } else {
            POS_INFINITY
        };
        return Part::Word(Word::new(tag, &[]));
    }
    let bits = value.to_bits();
    if value.abs() >= EXACT_DOUBLE_BOUND {
        return Part::Word(Word::new(LARGE_DOUBLE, &bits.to_le_bytes()));
    }
    let exponent = ((bits >> 52) & 0x7ff) as i16;
    let fraction = bits & ((1 << 52) - 1);
    let (mantissa, power) = if exponent == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1 << 52), exponent - 1075)
    };
    let mantissa = if value.is_sign_negative() {
        -i128::from(mantissa)
    } else {
        i128::from(mantissa)
    };
    Part::Word(normalized(mantissa, power, 0))
}

// The signed coefficient has no factors of 2 or 5, so the two exponents
// identify an exact rational for both base-two floats and base-ten decimals.
fn normalized(mut mantissa: i128, mut exp2: i16, mut exp5: i16) -> Word {
    if mantissa == 0 {
        return Word::new(NUMBER, &[0; 20]);
    }
    let twos = mantissa.trailing_zeros();
    mantissa >>= twos;
    exp2 += twos as i16;
    while mantissa % 5 == 0 {
        mantissa /= 5;
        exp5 += 1;
    }
    let mut raw = [0; 20];
    raw[..16].copy_from_slice(&mantissa.to_le_bytes());
    raw[16..18].copy_from_slice(&exp2.to_le_bytes());
    raw[18..].copy_from_slice(&exp5.to_le_bytes());
    Word::new(NUMBER, &raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use allocator_api2::alloc::Global;
    use novarocks_value_arrays::variant::EMPTY_METADATA;

    fn numeric(tag: u8, payload: impl AsRef<[u8]>) -> std::vec::Vec<u8> {
        let mut bytes = vec![tag << 2];
        bytes.extend_from_slice(payload.as_ref());
        bytes
    }

    fn root(bytes: &[u8]) -> VariantRef<'_> {
        VariantRef::from_parts(&EMPTY_METADATA, bytes).unwrap()
    }

    fn equal(left: VariantRef<'_>, right: VariantRef<'_>) -> bool {
        equal_in(left, right, &Global, &mut |_| Ok::<_, ()>(())).unwrap()
    }

    fn hash(value: VariantRef<'_>) -> KeyHash {
        hash_in(
            value,
            ByteHashAlgorithm::Fnv1a64 { seed: 0 },
            &Global,
            &mut |_| Ok::<_, ()>(()),
        )
        .unwrap()
    }

    fn probe(value: VariantRef<'_>) -> u64 {
        probe_hash(value, &Global, &mut |_| Ok(())).unwrap()
    }

    #[test]
    fn exact_values_use_one_key_across_primitive_widths() {
        let half = numeric(7, 0.5_f64.to_le_bytes());
        let half_decimal = numeric(8, [1, 5, 0, 0, 0]);
        assert!(equal(root(&half), root(&half_decimal)));
        assert_eq!(hash(root(&half)), hash(root(&half_decimal)));

        let decimal_tenth = numeric(8, [1, 1, 0, 0, 0]);
        let floating_tenth = numeric(7, 0.1_f64.to_le_bytes());
        assert!(!equal(root(&decimal_tenth), root(&floating_tenth)));
        assert!(equal(
            root(&[12, 0]),
            root(&numeric(7, (-0.0f64).to_le_bytes()))
        ));
    }

    #[test]
    fn wide_doubles_never_equal_exact_numbers() {
        for sign in [1, -1] {
            let coefficient = sign * 127605887595351923798765477786913079296_i128;
            let mut payload = vec![0];
            payload.extend_from_slice(&coefficient.to_le_bytes());
            let decimal = numeric(10, payload);
            // The conversion is exact, so only the magnitude separates them.
            let double = numeric(7, (coefficient as f64).to_le_bytes());
            assert_eq!(coefficient as f64 as i128, coefficient);
            assert!(!equal(root(&decimal), root(&double)));
            assert_ne!(hash(root(&decimal)), hash(root(&double)));
            assert!(equal(root(&decimal), root(&decimal)));

            let float = numeric(14, (coefficient as f32).to_le_bytes());
            assert!(equal(root(&double), root(&float)));
            assert_eq!(hash(root(&double)), hash(root(&float)));
            assert_eq!(probe(root(&double)), probe(root(&float)));

            let opposite = numeric(7, (-coefficient as f64).to_le_bytes());
            assert!(!equal(root(&double), root(&opposite)));
        }
        let bound = numeric(7, 1e38_f64.to_le_bytes());
        let below = 1e38_f64.next_down();
        let mut payload = vec![0];
        payload.extend_from_slice(&(below as i128).to_le_bytes());
        assert!(equal(
            root(&numeric(7, below.to_le_bytes())),
            root(&numeric(10, payload))
        ));
        let mut payload = vec![0];
        payload.extend_from_slice(&(1e38_f64 as i128).to_le_bytes());
        assert!(!equal(root(&bound), root(&numeric(10, payload))));
    }

    #[test]
    fn nan_never_matches_including_the_same_nested_backing() {
        let nan = numeric(7, f64::NAN.to_le_bytes());
        let mut bytes = vec![3, 1, 0, nan.len() as u8];
        bytes.extend_from_slice(&nan);
        let array = root(&bytes);
        assert!(!equal(array, array));
        assert!(!hash(array).matchable);
    }

    #[test]
    fn equality_and_hash_skip_dictionary_and_physical_layout_identity() {
        let sorted = VariantRef::from_parts(
            &[1, 2, 0, 1, 2, b'a', b'b'],
            &[2, 2, 0, 1, 0, 2, 4, 12, 1, 12, 2],
        )
        .unwrap();
        let permuted = VariantRef::from_parts(
            &[1, 2, 0, 1, 2, b'b', b'a'],
            &[2, 2, 1, 0, 2, 0, 4, 12, 2, 12, 1],
        )
        .unwrap();
        assert!(equal(sorted, permuted));
        assert_eq!(hash(sorted), hash(permuted));
    }

    #[test]
    fn time_precision_is_normalized_but_zonedness_is_retained() {
        let utc_micros = numeric(12, (-10_i64).to_le_bytes());
        let utc_nanos = numeric(18, (-10_000_i64).to_le_bytes());
        let local_nanos = numeric(19, (-10_000_i64).to_le_bytes());
        assert!(equal(root(&utc_micros), root(&utc_nanos)));
        assert_eq!(hash(root(&utc_micros)), hash(root(&utc_nanos)));
        assert!(!equal(root(&utc_micros), root(&local_nanos)));
    }
}
