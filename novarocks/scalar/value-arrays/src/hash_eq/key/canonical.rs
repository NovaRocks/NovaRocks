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

//! Complete typed keys for callers with installed JSON and Variant leaf operations.

use super::*;
use std::cmp::Ordering;

pub type KeyWriter<'a, E> = dyn FnMut(&[u8]) -> Result<(), ValueFailure<E>> + 'a;
pub type VariantLeafWriter<'a, E> = dyn FnMut(VariantRef<'_>, &mut Work<'_, E>, &mut KeyWriter<'_, E>) -> Result<bool, ValueFailure<E>>
    + 'a;

type JsonLeafWriter<'a, E> =
    dyn FnMut(JsonKeyInput<'_>, &mut KeyWriter<'_, E>) -> Result<(), ValueFailure<E>> + 'a;

impl PreparedKeyOperations {
    /// Write a grouping key in its complete declared domain. SQL NULL children
    /// are part of the key; the caller decides whether a root NULL participates.
    pub fn write_key_with_variant<A: Allocator + Clone, E>(
        &self,
        values: &BoundKeyArray<'_>,
        row: usize,
        allocator: &A,
        work: &mut Work<'_, E>,
        write_variant: &mut VariantLeafWriter<'_, E>,
        emit: &mut KeyWriter<'_, E>,
    ) -> Result<bool, ValueFailure<E>> {
        if self.relation != KeyRelation::Identical || !self.variant_leaves || self.has_json_leaves()
        {
            return Err(invalid(ValueViolation::Layout).into());
        }
        self.write_key_with_json_and_variant(
            (values, row),
            allocator,
            work,
            &mut |_, _| Err(invalid(ValueViolation::Layout).into()),
            write_variant,
            emit,
        )
    }

    /// Supply a canonical JSON key exactly once per leaf. This encoder owns
    /// the surrounding tag and length, including inside unordered MAPs.
    pub fn write_key_with_json_and_variant<A: Allocator + Clone, E>(
        &self,
        (values, row): (&BoundKeyArray<'_>, usize),
        allocator: &A,
        work: &mut Work<'_, E>,
        write_json: &mut JsonLeafWriter<'_, E>,
        write_variant: &mut VariantLeafWriter<'_, E>,
        emit: &mut KeyWriter<'_, E>,
    ) -> Result<bool, ValueFailure<E>> {
        if self.relation != KeyRelation::Identical || !self.variant_leaves {
            return Err(invalid(ValueViolation::Layout).into());
        }
        self.check_input(values, work)?;
        write_key(
            values.position(row)?,
            allocator,
            work,
            write_json,
            write_variant,
            emit,
        )
    }
}

/// Tags and fixed little-endian lengths make the key self-delimiting. Physical
/// storage, including container offsets, stays outside the key.
fn write_key<A: Allocator + Clone, E>(
    position: Position<'_>,
    allocator: &A,
    work: &mut Work<'_, E>,
    write_json: &mut JsonLeafWriter<'_, E>,
    write_variant: &mut VariantLeafWriter<'_, E>,
    emit: &mut KeyWriter<'_, E>,
) -> Result<bool, ValueFailure<E>> {
    let mut matchable = true;
    match position.read(work)? {
        Value::Null => emit(&[0])?,
        Value::Float32(value) => {
            emit(&[1])?;
            emit(&canonical_f32_bits(value).to_le_bytes())?;
        }
        Value::Float64(value) => {
            emit(&[2])?;
            emit(&canonical_f64_bits(value).to_le_bytes())?;
        }
        Value::Inline(bytes, width) => {
            emit(&[3, width as u8])?;
            emit(&bytes[..width])?;
        }
        Value::Bytes(bytes) => {
            emit_header(emit, 4, bytes.len())?;
            emit_bytes(emit, bytes, work)?;
        }
        Value::Number(value) => {
            let bytes = value.xxhash64_input();
            emit_header(emit, 8, bytes.len())?;
            emit_bytes(emit, bytes, work)?;
        }
        Value::Variant(value) => {
            emit(&[5])?;
            matchable = write_variant(value, work, emit)?;
        }
        Value::Json(input) => write_json(input, &mut |bytes| {
            emit_header(emit, 9, bytes.len())?;
            emit_bytes(emit, bytes, work)
        })?,
        Value::Sequence(sequence) => {
            emit_header(emit, 6, sequence.len())?;
            for index in 0..sequence.len() {
                matchable &= write_key(
                    sequence.at(index),
                    allocator,
                    work,
                    write_json,
                    write_variant,
                    emit,
                )?;
            }
        }
        Value::Map(map) => {
            emit_header(emit, 7, map.rows.len())?;
            if !map.rows.is_empty() {
                let mut entries = AllocatedVec::new_in(allocator.clone());
                reserve(&mut entries, map.rows.len())?;
                for row in map.rows.clone() {
                    let mut entry = AllocatedVec::new_in(allocator.clone());
                    let mut append = |bytes: &[u8]| {
                        reserve(&mut entry, bytes.len())?;
                        entry.extend_from_slice(bytes);
                        Ok(())
                    };
                    matchable &= write_key(
                        map.key(row),
                        allocator,
                        work,
                        write_json,
                        write_variant,
                        &mut append,
                    )?;
                    matchable &= write_key(
                        map.value(row),
                        allocator,
                        work,
                        write_json,
                        write_variant,
                        &mut append,
                    )?;
                    entries.push(entry);
                }
                sort_entries(&mut entries, work)?;
                for entry in entries {
                    emit_bytes(emit, &entry, work)?;
                }
            }
        }
    }
    Ok(matchable)
}

fn reserve<T, A: Allocator>(
    values: &mut AllocatedVec<T, A>,
    additional: usize,
) -> Result<(), ValueError> {
    values
        .try_reserve(additional)
        .map_err(|source| ValueError::Allocator {
            requested: values
                .len()
                .saturating_add(additional)
                .saturating_mul(size_of::<T>()),
            source,
        })
}

fn emit_header<E>(
    emit: &mut KeyWriter<'_, E>,
    tag: u8,
    width: usize,
) -> Result<(), ValueFailure<E>> {
    emit(&[tag])?;
    emit(&(width as u64).to_le_bytes())
}

fn emit_bytes<E>(
    emit: &mut KeyWriter<'_, E>,
    bytes: &[u8],
    work: &mut Work<'_, E>,
) -> Result<(), ValueFailure<E>> {
    for part in bytes.chunks(BYTE_BLOCK) {
        work(part.len()).map_err(ValueFailure::Caller)?;
        emit(part)?;
    }
    Ok(())
}

fn sort_entries<A: Allocator, E>(
    entries: &mut [AllocatedVec<u8, A>],
    work: &mut Work<'_, E>,
) -> Result<(), ValueFailure<E>> {
    // In-place heapsort lets a comparison return the original Work failure.
    for root in (0..entries.len() / 2).rev() {
        sift(entries, root, work)?;
    }
    for end in (1..entries.len()).rev() {
        entries.swap(0, end);
        sift(&mut entries[..end], 0, work)?;
    }
    Ok(())
}

fn sift<A: Allocator, E>(
    entries: &mut [AllocatedVec<u8, A>],
    mut root: usize,
    work: &mut Work<'_, E>,
) -> Result<(), ValueFailure<E>> {
    while root < entries.len() / 2 {
        let mut child = 2 * root + 1;
        if child + 1 < entries.len() && lex_less(&entries[child], &entries[child + 1], work)? {
            child += 1;
        }
        if !lex_less(&entries[root], &entries[child], work)? {
            return Ok(());
        }
        entries.swap(root, child);
        root = child;
    }
    Ok(())
}

fn lex_less<E>(left: &[u8], right: &[u8], work: &mut Work<'_, E>) -> Result<bool, ValueFailure<E>> {
    let length = left.len().min(right.len());
    work(1).map_err(ValueFailure::Caller)?;
    for (left, right) in left[..length]
        .chunks(BYTE_BLOCK)
        .zip(right[..length].chunks(BYTE_BLOCK))
    {
        work(left.len()).map_err(ValueFailure::Caller)?;
        match left.cmp(right) {
            Ordering::Less => return Ok(true),
            Ordering::Greater => return Ok(false),
            Ordering::Equal => {}
        }
    }
    Ok(left.len() < right.len())
}
