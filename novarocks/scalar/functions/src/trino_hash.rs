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

//! Trino value operators shared by hash recipes and map lookup.
//! The caller chooses HASH_CODE or XX_HASH_64 and owns the traversal budget.
use crate::KernelFailure;
use crate::json_value::{
    Container as JsonContainer, Entries as JsonEntries, Kind as JsonKind, Node as JsonNode,
    Number as JsonNumber, Scalar as JsonScalar,
};
use crate::kernel_control::{internal, invalid};
use arrow_array::Array;
use novarocks_scalar_types::{PICOS_PER_DAY, PICOS_PER_MINUTE, TemporalType, TemporalValue};
use novarocks_value_arrays::{control::Work, decode::PreparedTemporalArray};
use xxhash_rust::xxh64::{Xxh64, xxh64};
// Trino uses separate numerical HASH_CODE and XX_HASH_64 operators. TypeOperators
// uses XX_HASH_64 for a HASH_CODE request only when a type has no HASH_CODE.
#[derive(Clone, Copy, Debug)]
pub(crate) enum HashOperation {
    XxHash64,
    HashCode,
}

impl HashOperation {
    pub(crate) fn long(self, value: i64) -> u64 {
        match self {
            Self::XxHash64 => hash_long(value),
            Self::HashCode => (value as u64)
                .wrapping_mul(0xc2b2_ae3d_27d4_eb4f)
                .rotate_left(31)
                .wrapping_mul(0x9e37_79b1_85eb_ca87),
        }
    }
}

pub(crate) fn temporal_hash(
    operation: HashOperation,
    temporal: TemporalType,
    array: &dyn Array,
    row: usize,
) -> Result<u64, KernelFailure> {
    let array = PreparedTemporalArray::bind(temporal, array, true)
        .map_err(|_| invalid("invalid temporal hash carrier"))?;
    let value = array
        .value(row)
        .map_err(|_| invalid("value hash cannot read its prepared temporal value"))?
        .ok_or_else(|| {
            invalid("value hash found a hidden top-level null in the temporal carrier")
        })?;
    let precision = temporal.precision().digits();
    Ok(match (temporal, value) {
        (TemporalType::Time(_), TemporalValue::Time(picos)) => operation.long(picos),
        (
            TemporalType::TimeWithTimeZone(_),
            TemporalValue::TimeWithTimeZone {
                picos,
                offset_minutes,
            },
        ) => {
            let utc = normalized_time(picos, offset_minutes);
            // The reference short TIME WITH TIME ZONE stores nanoseconds.
            operation.long(if precision <= 9 { utc / 1_000 } else { utc })
        }
        (TemporalType::Timestamp(_), TemporalValue::Timestamp(clock))
        | (TemporalType::Interval(_), TemporalValue::IntervalDayTime(clock)) => {
            if precision <= 6 {
                operation.long(clock.micros())
            } else {
                hash_long(clock.micros()) ^ hash_long(i64::from(clock.picoseconds_of_microsecond()))
            }
        }
        (
            TemporalType::TimestampWithTimeZone(_),
            TemporalValue::TimestampWithTimeZone { instant, .. },
        ) => {
            if precision <= 3 {
                operation.long(instant.floor_millis())
            } else {
                hash_long(instant.floor_millis())
                    ^ hash_long(instant.as_picos().rem_euclid(1_000_000_000) as i64)
            }
        }
        (TemporalType::Interval(_), TemporalValue::IntervalYearMonth(months)) => {
            operation.long(i64::from(months))
        }
        _ => {
            return Err(invalid("value hash encountered a foreign temporal value"));
        }
    })
}

pub(crate) fn normalized_time(picos: i64, offset_minutes: i16) -> i64 {
    (picos - i64::from(offset_minutes) * PICOS_PER_MINUTE).rem_euclid(PICOS_PER_DAY)
}

pub(crate) fn fold_ordered(hash: u64, child: u64) -> u64 {
    hash.wrapping_mul(31).wrapping_add(child)
}

pub(crate) fn hash_long(value: i64) -> u64 {
    xxh64(&value.to_le_bytes(), 0)
}

pub(crate) fn hash_bytes(
    bytes: &[u8],
    work: &mut Work<'_, KernelFailure>,
) -> Result<u64, KernelFailure> {
    let mut hash = Xxh64::new(0);
    for chunk in bytes.chunks(256) {
        work(1)?;
        hash.update(chunk);
    }
    Ok(hash.digest())
}

pub(crate) fn malformed_json() -> KernelFailure {
    internal("value hash encountered malformed JSON value")
}

fn observed_json_kind<'a>(
    node: JsonNode<'a>,
    work: &mut Work<'_, KernelFailure>,
) -> Result<JsonKind<'a>, KernelFailure> {
    use crate::json_value::ObservedError;
    node.kind_observed(|| work(1)).map_err(|error| match error {
        ObservedError::Control(error) => error,
        ObservedError::Value(_) => malformed_json(),
    })
}

pub(crate) fn json_hash(
    node: JsonNode<'_>,
    work: &mut Work<'_, KernelFailure>,
) -> Result<u64, KernelFailure> {
    match observed_json_kind(node, work)? {
        JsonKind::Null => Ok(json_null_hash()),
        JsonKind::Scalar(scalar) => json_scalar_hash(scalar, work),
        JsonKind::Array(array) => json_container_hash(JsonHashFrame::new(array, false), work),
        JsonKind::Object(object) => json_container_hash(JsonHashFrame::new(object, true), work),
    }
}

fn json_null_hash() -> u64 {
    // Trino hashes its canonical binary JSON-null representation.
    xxh64(&[0xf3, 2], 0)
}

struct JsonHashFrame<'a> {
    entries: JsonEntries<'a>,
    object: bool,
    hash: u64,
    member_seed: Option<u64>,
}

impl<'a> JsonHashFrame<'a> {
    fn new(container: JsonContainer<'a>, object: bool) -> Self {
        Self {
            entries: container.entries(),
            object,
            hash: u64::from(!object),
            member_seed: None,
        }
    }

    fn accept_child(&mut self, child: u64) {
        self.hash = match self.member_seed.take() {
            Some(seed) => self.hash.wrapping_add(xxh64(&child.to_le_bytes(), seed)),
            None => fold_ordered(self.hash, child),
        };
    }
}

fn json_container_hash(
    root: JsonHashFrame<'_>,
    work: &mut Work<'_, KernelFailure>,
) -> Result<u64, KernelFailure> {
    // Follow the JSON value decoder's container depth without a recursive
    // Rust call per nested element or per-value heap scratch.
    let mut frames = [const { None }; crate::json_value::MAX_DEPTH];
    frames[0] = Some(root);
    let mut depth = 1;
    let mut child_hash = None;
    loop {
        let frame = frames[depth - 1].as_mut().expect("current JSON container");
        if let Some(child) = child_hash.take() {
            frame.accept_child(child);
        }
        let Some(entry) = frame.entries.next() else {
            let result = frame.hash;
            depth -= 1;
            if depth == 0 {
                return Ok(result);
            }
            child_hash = Some(result);
            continue;
        };
        let entry = entry.map_err(|_| malformed_json())?;
        if frame.object {
            let name = entry.key.ok_or_else(malformed_json)?;
            frame.member_seed = Some(hash_bytes(name.as_bytes(), work)?);
        }
        let nested = match observed_json_kind(entry.value, work)? {
            JsonKind::Null => {
                child_hash = Some(json_null_hash());
                continue;
            }
            JsonKind::Scalar(scalar) => {
                child_hash = Some(json_scalar_hash(scalar, work)?);
                continue;
            }
            JsonKind::Array(array) => JsonHashFrame::new(array, false),
            JsonKind::Object(object) => JsonHashFrame::new(object, true),
        };
        let slot = frames.get_mut(depth).ok_or_else(malformed_json)?;
        *slot = Some(nested);
        depth += 1;
    }
}

fn json_scalar_hash(
    scalar: JsonScalar<'_>,
    work: &mut Work<'_, KernelFailure>,
) -> Result<u64, KernelFailure> {
    let hash = match scalar {
        JsonScalar::Boolean(value) => {
            if value {
                1231
            } else {
                1237
            }
        }
        JsonScalar::String(value) => hash_bytes(value.as_bytes(), work)?,
        JsonScalar::TinyInt(value) => decimal_hash(i128::from(value), 0),
        JsonScalar::SmallInt(value) => decimal_hash(i128::from(value), 0),
        JsonScalar::Integer(value) => decimal_hash(i128::from(value), 0),
        JsonScalar::BigInt(value) => decimal_hash(i128::from(value), 0),
        JsonScalar::Real(value) => float_decimal_hash(f64::from(value)),
        JsonScalar::Double(value) => float_decimal_hash(value),
        JsonScalar::Decimal {
            coefficient, scale, ..
        } => decimal_hash(coefficient, i32::from(scale)),
        JsonScalar::Number(JsonNumber::Finite { coefficient, scale }) => {
            normalized_decimal_hash(coefficient, scale)
        }
        JsonScalar::Number(JsonNumber::NaN) => 0x7ff8_0000_0000_0000,
        JsonScalar::Number(JsonNumber::PositiveInfinity) => f64::INFINITY.to_bits(),
        JsonScalar::Number(JsonNumber::NegativeInfinity) => f64::NEG_INFINITY.to_bits(),
        JsonScalar::Date(value) => json_datetime_hash(1, i64::from(value), 0),
        JsonScalar::Temporal { value, .. } => match value {
            TemporalValue::Time(picos) => json_datetime_hash(2, picos, 0),
            TemporalValue::TimeWithTimeZone {
                picos,
                offset_minutes,
            } => json_datetime_hash(3, normalized_time(picos, offset_minutes), 0),
            TemporalValue::Timestamp(value) => json_datetime_hash(
                4,
                value.micros(),
                i64::from(value.picoseconds_of_microsecond()),
            ),
            TemporalValue::TimestampWithTimeZone { instant, .. } => json_datetime_hash(
                5,
                instant.floor_millis(),
                instant.as_picos().rem_euclid(1_000_000_000) as i64,
            ),
            TemporalValue::IntervalYearMonth(_) | TemporalValue::IntervalDayTime(_) => {
                return Err(malformed_json());
            }
        },
    };
    Ok(hash)
}

fn json_datetime_hash(kind: i64, value: i64, fraction: i64) -> u64 {
    fn java_long_hash(value: i64) -> i64 {
        i64::from(((value as u64) ^ ((value as u64) >> 32)) as i32)
    }
    (31 * (31 * kind + java_long_hash(value)) + java_long_hash(fraction)) as u64
}

fn float_decimal_hash(value: f64) -> u64 {
    match crate::json_value::java_double_decimal(value) {
        Some((coefficient, scale)) => decimal_hash(i128::from(coefficient), scale),
        None if value.is_nan() => 0x7ff8_0000_0000_0000,
        None => value.to_bits(),
    }
}

// Normalize typed JSON scalars with the same decimal equivalence as F6's
// canonical comparison key. NUMBER leaves already have normalized components.
fn decimal_hash(mut coefficient: i128, mut scale: i32) -> u64 {
    if coefficient == 0 {
        return 0;
    }
    while coefficient % 10 == 0 {
        coefficient /= 10;
        scale -= 1;
    }
    normalized_decimal_hash(&coefficient.to_le_bytes(), scale)
}

// Java BigDecimal.hashCode combines scale with the signed BigInteger word
// hash. The coefficient is little-endian two's complement; reading
// magnitude words from low to high avoids allocating a reversed copy.
fn normalized_decimal_hash(coefficient: &[u8], scale: i32) -> u64 {
    let negative = coefficient.last().is_some_and(|byte| byte & 128 != 0);
    let mut carry = u32::from(negative);
    let mut factor = 1_u32;
    let mut hash = 0_u32;
    for bytes in coefficient.chunks(4) {
        let mut word = [if negative { 255 } else { 0 }; 4];
        word[..bytes.len()].copy_from_slice(bytes);
        let word = u32::from_le_bytes(word);
        let magnitude = if negative {
            let (value, overflow) = (!word).overflowing_add(carry);
            carry = u32::from(overflow);
            value
        } else {
            word
        };
        hash = hash.wrapping_add(magnitude.wrapping_mul(factor));
        factor = factor.wrapping_mul(31);
    }
    if negative {
        hash = hash.wrapping_neg();
    }
    let hash = (hash as i32).wrapping_mul(31).wrapping_add(scale);
    i64::from(hash) as u64
}

pub(crate) fn probe_leaf(
    input: novarocks_value_arrays::hash_eq::ProbeLeaf<'_>,
    allocator: &crate::aggregate_host_allocator::HostAggregateAllocator,
    work: &mut Work<'_, KernelFailure>,
) -> Result<u64, novarocks_value_arrays::ValueFailure<KernelFailure>> {
    use HashOperation::HashCode;
    use novarocks_value_arrays::{ValueFailure, hash_eq::ProbeLeaf};
    match input {
        ProbeLeaf::Long(n) => Ok(HashCode.long(n)),
        ProbeLeaf::Boolean(b) => Ok(hash_long(i64::from(b))),
        ProbeLeaf::Wide(bytes) => {
            if bytes.len() != 16 {
                return Err(ValueFailure::Caller(invalid("expected a 128-bit map key")));
            }
            Ok(xxh64(&bytes[..8], 0) ^ xxh64(&bytes[8..], 0))
        }
        ProbeLeaf::Bytes(bytes) => hash_bytes(bytes, work).map_err(ValueFailure::Caller),
        ProbeLeaf::Temporal(ty, array, row) => {
            temporal_hash(HashCode, ty, array, row).map_err(ValueFailure::Caller)
        }
        ProbeLeaf::Json(input) => {
            let node = JsonNode::from_root(input.bytes())
                .map_err(|_| ValueFailure::Caller(malformed_json()))?;
            json_hash(node, work).map_err(ValueFailure::Caller)
        }
        ProbeLeaf::Variant(value) => {
            crate::variant_value::relation::probe_hash(value, allocator, work)
        }
    }
}
