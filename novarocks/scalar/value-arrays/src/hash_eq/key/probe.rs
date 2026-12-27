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

//! Trino map lookups expose the occupied probe path through UNKNOWN equality.
//! The value reader owns traversal. The caller provides type-specific leaf hashes.
use super::*;
use novarocks_scalar_types::TemporalType;

pub enum ProbeLeaf<'a> {
    Long(i64),
    Boolean(bool),
    Wide(&'a [u8]),
    Bytes(&'a [u8]),
    Temporal(TemporalType, &'a dyn Array, usize),
    Json(JsonKeyInput<'a>),
    Variant(VariantRef<'a>),
}

pub type ProbeLeafHash<'a, E> =
    dyn FnMut(ProbeLeaf<'_>, &mut Work<'_, E>) -> Result<u64, ValueFailure<E>> + 'a;

/// MapHashTables.computePosition folds the two halves as an unsigned Java int.
pub fn trino_map_slot(hash: u64, slots: usize) -> usize {
    let folded = (hash ^ (hash >> 32)) as u32;
    ((u128::from(folded) * slots as u128) >> 32) as usize
}

pub(super) fn probe_hash<E>(
    position: Position<'_>,
    work: &mut Work<'_, E>,
    leaf: &mut ProbeLeafHash<'_, E>,
) -> Result<u64, ValueFailure<E>> {
    let value = position.read(work)?;
    let input = match &value {
        Value::Null => return Ok(0),
        Value::Float32(v) => ProbeLeaf::Long(i64::from(canonical_f32_bits(*v) as i32)),
        Value::Float64(v) => ProbeLeaf::Long(canonical_f64_bits(*v) as i64),
        Value::Inline(bytes, len) => match position.ty.kind() {
            ValueKind::Scalar(DataType::Boolean) => ProbeLeaf::Boolean(bytes[0] != 0),
            ValueKind::Scalar(DataType::Decimal128(19.., _)) => ProbeLeaf::Wide(&bytes[..*len]),
            ValueKind::Temporal(ty) => {
                let KeySource::Arrow(array, row) = position.source else {
                    return Err(invalid(ValueViolation::Carrier).into());
                };
                ProbeLeaf::Temporal(*ty, array.as_ref(), row)
            }
            ValueKind::Scalar(DataType::Decimal256(_, _)) => {
                return Err(invalid(ValueViolation::Carrier).into());
            }
            _ => ProbeLeaf::Long(i64::from_le_bytes(bytes[..8].try_into().unwrap())),
        },
        Value::Bytes(bytes) if matches!(readable_leaf(position.ty)?, Some(KeyLeaf::FixedBytes)) => {
            ProbeLeaf::Wide(bytes)
        }
        Value::Bytes(bytes) => ProbeLeaf::Bytes(bytes),
        Value::Number(n) => ProbeLeaf::Bytes(n.xxhash64_input()),
        Value::Json(input) => ProbeLeaf::Json(*input),
        Value::Variant(v) => ProbeLeaf::Variant(*v),
        Value::Sequence(items) => {
            let mut hash = u64::from(matches!(position.ty.kind(), ValueKind::Struct(_)));
            for i in 0..items.len() {
                hash = hash
                    .wrapping_mul(31)
                    .wrapping_add(probe_hash(items.at(i), work, leaf)?);
            }
            return Ok(hash);
        }
        Value::Map(map) => {
            let mut hash = 0u64;
            for row in map.rows.clone() {
                hash = hash.wrapping_add(
                    probe_hash(map.key(row), work, leaf)? ^ probe_hash(map.value(row), work, leaf)?,
                );
            }
            return Ok(hash);
        }
    };
    leaf(input, work)
}

impl PreparedKeyOperations {
    pub fn probe_hash<E>(
        &self,
        values: &BoundKeyArray<'_>,
        row: usize,
        work: &mut Work<'_, E>,
        leaf: &mut ProbeLeafHash<'_, E>,
    ) -> Result<u64, ValueFailure<E>> {
        self.check_input(values, work)?;
        probe_hash(values.position(row)?, work, leaf)
    }

    /// Use the same probe semantics recursively for MAP fields in a key.
    #[allow(clippy::too_many_arguments)]
    pub fn compare_probe_keys<A: Allocator + Clone, E>(
        &self,
        left: &BoundKeyArray<'_>,
        right: &BoundKeyArray<'_>,
        rows: (usize, usize),
        allocator: &A,
        json: Option<&mut dyn JsonKeyStorage<E>>,
        work: &mut Work<'_, E>,
        compare_variant: &mut VariantLeafComparison<'_, E>,
        hash: &mut ProbeLeafHash<'_, E>,
    ) -> Result<KeyComparison, ValueFailure<E>> {
        self.check_pair(left, right, work)?;
        if self.relation != KeyRelation::Equal {
            return Err(invalid(ValueViolation::Layout).into());
        }
        ComparisonWork {
            relation: self.relation,
            growth: &mut |_| Ok(()),
            work,
            allocator,
            json,
            compare_variant,
            hash: MapHash::Probe(hash),
        }
        .compare(left.position(rows.0)?, right.position(rows.1)?)
    }
}
