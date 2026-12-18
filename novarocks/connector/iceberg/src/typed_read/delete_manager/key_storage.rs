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

//! Append-only records for a single equality union. All references in the
//! table are offsets, so neither rehashing nor growing a block directory moves
//! the payload. The caller supplies the allocator for both directories too.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use allocator_api2::{alloc::Allocator, vec::Vec as AllocVec};
use hashbrown::HashTable;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_functions::allocation_failure::AllocationRefusalSource;

use super::{EqualityFieldGroup, UNION_SHARDS, corrupt};
use crate::file_reader::equality_delete::{BorrowedPart, EqualityPart};

/// Match the allocator refusal to its synchronous container operation.
pub(super) trait KeyAllocator: Allocator + Clone {
    fn reserve<E: AllocationRefusalSource>(
        &self,
        operation: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), ConnectorError>;
}

/// The one normalized row, including its hash, serves all applicable buckets.
#[derive(Clone, Copy)]
pub(super) struct Key<'a> {
    parts: &'a [BorrowedPart<'a>],
    hash: u64,
}

impl<'a> Key<'a> {
    pub(super) fn new(parts: &'a [BorrowedPart<'a>]) -> Self {
        let mut hasher = DefaultHasher::new();
        parts.hash(&mut hasher);
        Self {
            parts,
            hash: hasher.finish(),
        }
    }

    #[cfg(test)]
    pub(super) fn with_hash(self, hash: u64) -> Self {
        Self { hash, ..self }
    }
}

impl<B> EqualityPart<B> {
    fn map_bytes<T>(self, map: impl FnOnce(B) -> T) -> EqualityPart<T> {
        use EqualityPart as P;
        match self {
            P::Null => P::Null,
            P::Boolean(v) => P::Boolean(v),
            P::Int(v) => P::Int(v),
            P::Long(v) => P::Long(v),
            P::Float(v) => P::Float(v),
            P::Double(v) => P::Double(v),
            P::Decimal(v) => P::Decimal(v),
            P::Uuid(v) => P::Uuid(v),
            P::String(v) => P::String(map(v)),
            P::Binary(v) => P::Binary(map(v)),
        }
    }
}

#[derive(Clone, Copy)]
struct Span {
    block: usize,
    start: usize,
    len: usize,
}

struct Blocks<T, A: KeyAllocator>(AllocVec<AllocVec<T, A>, A>);

impl<T: Copy, A: KeyAllocator> Blocks<T, A> {
    fn new(alloc: A) -> Self {
        Self(AllocVec::new_in(alloc))
    }

    fn get(&self, span: Span) -> &[T] {
        if span.len == 0 {
            return &[];
        }
        &self.0[span.block][span.start..span.start + span.len]
    }

    fn ensure_room(&mut self, count: usize) -> Result<(), ConnectorError> {
        if count == 0
            || self
                .0
                .last()
                .is_some_and(|b| b.capacity() - b.len() >= count)
        {
            return Ok(());
        }
        // Start at the query attribution threshold. Amortize directory growth
        // up to page-sized chunks; a larger row gets all the space it needs.
        let chunk_bytes = (512usize << self.0.len().min(3)).max(size_of::<T>());
        let capacity = count.max(chunk_bytes.div_ceil(size_of::<T>()));
        let alloc = self.0.allocator().clone();
        alloc.reserve(|| self.0.try_reserve(1))?;
        let mut block = AllocVec::new_in(alloc.clone());
        alloc.reserve(|| block.try_reserve_exact(capacity))?;
        self.0.push(block);
        Ok(())
    }

    fn append(&mut self, count: usize, write: impl FnOnce(&mut AllocVec<T, A>)) -> Span {
        if count == 0 {
            return Span {
                block: 0,
                start: 0,
                len: 0,
            };
        }
        let block = self.0.len() - 1;
        let target = &mut self.0[block];
        let start = target.len();
        debug_assert!(target.capacity() - start >= count);
        write(target);
        debug_assert_eq!(target.len() - start, count);
        Span {
            block,
            start,
            len: count,
        }
    }

    fn usage(&self) -> (usize, usize) {
        self.0.iter().fold((0, 0), |(used, capacity), block| {
            (
                used + size_of_val(&block[..]),
                capacity + block.capacity() * size_of::<T>(),
            )
        })
    }
}

struct KeyBlocks<A: KeyAllocator> {
    fixed: Blocks<EqualityPart<Span>, A>,
    bytes: Blocks<u8, A>,
}

impl<A: KeyAllocator> KeyBlocks<A> {
    fn matches(&self, stored: Span, key: Key<'_>) -> bool {
        self.fixed
            .get(stored)
            .iter()
            .map(|part| part.map_bytes(|span| self.bytes.get(span)))
            .eq(key.parts.iter().copied())
    }

    fn reserve(&mut self, key: Key<'_>) -> Result<(), ConnectorError> {
        let bytes = key
            .parts
            .iter()
            .try_fold(0usize, |size, part| match part {
                EqualityPart::String(bytes) | EqualityPart::Binary(bytes) => {
                    size.checked_add(bytes.len())
                }
                _ => Some(size),
            })
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "Iceberg equality key byte length overflows usize",
                )
            })?;
        self.fixed.ensure_room(key.parts.len())?;
        self.bytes.ensure_room(bytes)
    }

    fn append(&mut self, key: Key<'_>) -> Span {
        self.fixed.append(key.parts.len(), |record| {
            for part in key.parts {
                record.push(part.map_bytes(|bytes| {
                    self.bytes
                        .append(bytes.len(), |block| block.extend_from_slice(bytes))
                }));
            }
        })
    }
}

struct Entry {
    hash: u64,
    max_sequence: i64,
    key: Span,
}

struct Shard<A: KeyAllocator> {
    table: HashTable<Entry, A>,
    blocks: KeyBlocks<A>,
}

impl<A: KeyAllocator> Shard<A> {
    fn merge(
        &mut self,
        key: Key<'_>,
        sequence: i64,
        check: impl FnOnce() -> Result<(), ConnectorError>,
    ) -> Result<(), ConnectorError> {
        if let Some(hit) = self.table.find_mut(key.hash, |entry| {
            entry.hash == key.hash && self.blocks.matches(entry.key, key)
        }) {
            hit.max_sequence = hit.max_sequence.max(sequence);
            return Ok(());
        }
        let alloc = self.table.allocator().clone();
        alloc.reserve(|| self.table.try_reserve(1, |entry| entry.hash))?;
        self.blocks.reserve(key)?;
        check()?;
        // No other writer can consume the slot. No fallible work remains.
        let entry = Entry {
            hash: key.hash,
            max_sequence: sequence,
            key: self.blocks.append(key),
        };
        self.table
            .insert_unique(key.hash, entry, |entry| entry.hash);
        Ok(())
    }
}

pub(super) struct EqualityUnion<A: KeyAllocator> {
    pub(super) group: EqualityFieldGroup,
    shards: [Mutex<Shard<A>>; UNION_SHARDS],
    pub(super) probes: AtomicUsize,
}

#[derive(Default, Debug, PartialEq)]
pub(super) struct KeyUsage {
    pub(super) keys: usize,
    pub(super) table_capacity: usize,
    pub(super) record_capacity_bytes: usize,
    pub(super) byte_capacity: usize,
    pub(super) payload_bytes: usize,
}

impl<A: KeyAllocator> EqualityUnion<A> {
    pub(super) fn new(group: EqualityFieldGroup, alloc: A) -> Self {
        Self {
            group,
            shards: std::array::from_fn(|_| {
                Mutex::new(Shard {
                    table: HashTable::new_in(alloc.clone()),
                    blocks: KeyBlocks {
                        fixed: Blocks::new(alloc.clone()),
                        bytes: Blocks::new(alloc.clone()),
                    },
                })
            }),
            probes: AtomicUsize::new(0),
        }
    }

    pub(super) fn merge(
        &self,
        key: Key<'_>,
        sequence: i64,
        check: impl FnOnce() -> Result<(), ConnectorError>,
    ) -> Result<(), ConnectorError> {
        self.shards[key.hash as usize % UNION_SHARDS]
            .lock()
            .map_err(|e| corrupt(e.to_string()))?
            .merge(key, sequence, check)
    }

    pub(super) fn deletes(&self, key: Key<'_>, sequence: i64) -> Result<bool, ConnectorError> {
        let shard = self.shards[key.hash as usize % UNION_SHARDS]
            .lock()
            .map_err(|e| corrupt(e.to_string()))?;
        self.probes.fetch_add(1, Ordering::Relaxed);
        Ok(shard
            .table
            .find(key.hash, |entry| {
                entry.hash == key.hash && shard.blocks.matches(entry.key, key)
            })
            .is_some_and(|entry| entry.max_sequence > sequence))
    }

    pub(super) fn diagnostics(&self) -> Result<KeyUsage, ConnectorError> {
        let mut usage = KeyUsage::default();
        for shard in &self.shards {
            let shard = shard.lock().map_err(|e| corrupt(e.to_string()))?;
            let (fixed, record_capacity) = shard.blocks.fixed.usage();
            let (bytes, byte_capacity) = shard.blocks.bytes.usage();
            usage.keys += shard.table.len();
            usage.table_capacity += shard.table.capacity();
            usage.record_capacity_bytes += record_capacity;
            usage.byte_capacity += byte_capacity;
            usage.payload_bytes += fixed + bytes;
        }
        Ok(usage)
    }
}

impl KeyAllocator for novarocks_connector_api::connector::ConnectorAllocator {
    fn reserve<E: AllocationRefusalSource>(
        &self,
        operation: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), ConnectorError> {
        self.reserve(operation, |error| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                format!("Iceberg equality key storage reservation failed: {error:?}"),
            )
        })
    }
}
