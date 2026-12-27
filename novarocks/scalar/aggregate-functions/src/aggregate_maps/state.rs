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
//! Allocation-tracked key representatives and per-key payloads.
use super::*;
use allocator_api2::vec::Vec as HostVec;
use hashbrown::{HashMap, hash_map::DefaultHashBuilder};
use novarocks_functions::aggregate_scalar::{StateRows, tracked_scalar_heap_capacity};
use novarocks_functions::json_canonical::JsonPreparedKeys;
use novarocks_functions::position_order::scratch;
use novarocks_functions::variant_value::relation;
use novarocks_scalar_types::KeyComparison;
use novarocks_value_arrays::{ValueFailure, hash_eq::ByteHashAlgorithm};

const KEY_HASH: ByteHashAlgorithm = ByteHashAlgorithm::Fnv1a64 {
    seed: 0xcbf2_9ce4_8422_2325,
};
type Index<K> = HashMap<K, usize, DefaultHashBuilder, Allocator>;
type Rows<T> = HostVec<T, Allocator>;

pub(super) struct Entry {
    pub key: Scalar,
    pub value: Option<Scalar>,
    pub seen: bool,
    pub rows: Rows<usize>,
    next: Option<usize>,
}
pub(crate) struct State {
    pub(super) alloc: Allocator,
    pub(super) entries: Rows<Entry>,
    keys: Index<u64>,
    distinct: Index<(usize, u64)>,
    next: Rows<Option<usize>>,
    pub(super) rows: StateRows<Option<Scalar>, Allocator>,
    bytes: usize,
    pub(super) failed: bool,
}

fn failure(e: ValueFailure<KernelFailure>, alloc: &Allocator) -> KernelFailure {
    match e {
        ValueFailure::Caller(e) => e,
        ValueFailure::Value(e) => alloc
            .take_recorded_failure()
            .unwrap_or_else(|| KernelFailure::from_domain(e)),
    }
}
fn hash(
    recipe: &PreparedKeyOperations,
    key: &Scalar,
    alloc: &Allocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<u64, KernelFailure> {
    let mut json = JsonPreparedKeys::new(alloc, work.control());
    recipe
        .hash_retained_collection(
            key,
            Some(&mut json),
            &mut |n| observe(n, work),
            &mut |v, w| relation::hash_in(v, KEY_HASH, alloc, w),
        )
        .map(|k| k.hash)
        .map_err(|e| failure(e, alloc))
}
fn same(
    recipe: &PreparedKeyOperations,
    a: &Scalar,
    b: &Scalar,
    alloc: &Allocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    let mut json = JsonPreparedKeys::new(alloc, work.control());
    let result = recipe
        .compare_retained_collection(
            a,
            b,
            alloc,
            Some(&mut json),
            &mut |n| observe(n, work),
            &mut |x, y, w| relation::equal_in(x, y, alloc, w),
            &mut |v, w| relation::hash_in(v, KEY_HASH, alloc, w),
        )
        .map_err(|e| failure(e, alloc))?;
    match result {
        KeyComparison::True => Ok(true),
        KeyComparison::False => Ok(false),
        _ => Err(internal("MAP aggregate identity is not total")),
    }
}
fn observe(n: usize, work: &mut EvaluationCheckpoints<'_>) -> Result<(), KernelFailure> {
    for _ in 0..n {
        work.step()?;
    }
    Ok(())
}
fn backing(value: &Scalar, work: &mut EvaluationCheckpoints<'_>) -> Result<usize, KernelFailure> {
    tracked_scalar_heap_capacity(value, &mut ScalarWork::new(Some(work)))
}
impl State {
    pub(super) fn new(alloc: Allocator) -> Self {
        Self {
            keys: Index::new_in(alloc.clone()),
            distinct: Index::new_in(alloc.clone()),
            entries: Rows::new_in(alloc.clone()),
            rows: StateRows::new(alloc.clone()),
            next: Rows::new_in(alloc.clone()),
            bytes: 0,
            alloc,
            failed: false,
        }
    }
    pub(super) fn retained_bytes(&self) -> usize {
        self.bytes
            + self.alloc.metadata_bytes()
            + self.keys.raw_table().allocation_info().1.size()
            + self.distinct.raw_table().allocation_info().1.size()
            + self.entries.capacity() * size_of::<Entry>()
            + self.rows.retained_bytes()
            + self.next.capacity() * size_of::<Option<usize>>()
    }
    pub(super) fn locate(
        &mut self,
        plan: &Plan,
        key: Scalar,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<usize, KernelFailure> {
        let hash = hash(&plan.keys, &key, &self.alloc, work)?;
        let head = self.keys.get(&hash).copied();
        let mut candidate = head;
        while let Some(i) = candidate {
            work.step()?;
            let entry = &self.entries[i];
            if same(&plan.keys, &entry.key, &key, &self.alloc, work)? {
                return Ok(i);
            }
            candidate = entry.next;
        }
        work.flush()?;
        self.keys
            .try_reserve(1)
            .map_err(|_| self.alloc.take_failure())?;
        self.entries
            .try_reserve(1)
            .map_err(|_| self.alloc.take_failure())?;
        self.bytes += backing(&key, work)?;
        let index = self.entries.len();
        self.entries.push(Entry {
            key,
            value: None,
            seen: false,
            rows: Rows::new_in(self.alloc.clone()),
            next: head,
        });
        self.keys.insert(hash, index);
        Ok(index)
    }
    pub(super) fn set(
        &mut self,
        index: usize,
        value: Option<Scalar>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if let Some(v) = &value {
            self.bytes += backing(v, work)?;
        }
        self.entries[index].seen = true;
        self.entries[index].value = value;
        Ok(())
    }
    pub(super) fn count(
        &mut self,
        index: usize,
        delta: i64,
        distinct: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if let Some(Scalar::Int64(n)) = &mut self.entries[index].value {
            if !distinct {
                *n = n
                    .checked_add(delta)
                    .ok_or_else(|| internal("histogram partial count overflow"))?;
            }
            return Ok(());
        }
        self.set(index, Some(Scalar::Int64(delta)), work)
    }
    // The representative index already identifies K. DISTINCT must still compare
    // every V sharing a hash, including SQL NULL. Window rows are deduplicated
    // separately with the retained ordering channels before reaching this point.
    fn admit(
        &mut self,
        recipe: &PreparedKeyOperations,
        index: usize,
        value: Option<&Scalar>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let hash = match value {
            Some(v) => hash(recipe, v, &self.alloc, work)?,
            None => 0,
        };
        let hash = (index, hash);
        let head = self.distinct.get(&hash).copied();
        let mut candidate = head;
        while let Some(row) = candidate {
            work.step()?;
            if match (value, self.rows.row(row)[0].as_ref()) {
                (Some(a), Some(b)) => same(recipe, a, b, &self.alloc, work)?,
                (None, None) => true,
                _ => false,
            } {
                return Ok(false);
            }
            candidate = self.next[row];
        }
        work.flush()?;
        self.distinct
            .try_reserve(1)
            .map_err(|_| self.alloc.take_failure())?;
        self.next
            .try_reserve(1)
            .map_err(|_| self.alloc.take_failure())?;
        self.distinct.insert(hash, self.rows.len());
        self.next.push(head);
        Ok(true)
    }
    pub(super) fn append<'a, 'b>(
        &mut self,
        plan: &Plan,
        index: usize,
        value: Option<Scalar>,
        order: impl Iterator<Item = (Input<'a>, &'b RetainedOrder)>,
        frame: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if !frame
            && let Some(recipe) = &plan.distinct_value
            && !self.admit(recipe, index, value.as_ref(), work)?
        {
            return Ok(());
        }
        if let Some(v) = &value {
            self.bytes += backing(v, work)?;
        }
        let indices = &mut self.entries[index].rows;
        let before = indices.capacity();
        work.flush()?;
        indices
            .try_reserve(1)
            .map_err(|_| self.alloc.take_failure())?;
        self.bytes += (indices.capacity() - before) * size_of::<usize>();
        indices.push(self.rows.len());
        if frame || plan.ordering.is_empty() {
            return self.rows.append(std::iter::once(value));
        }
        let mut row = scratch(1 + plan.ordering.len(), &self.alloc)?;
        row.push(value);
        for ((array, row_index), key) in order {
            work.step()?;
            let scalar = key.read(
                array,
                row_index,
                &self.alloc,
                &mut ScalarWork::new(Some(work)),
            )?;
            if let Some(v) = &scalar {
                self.bytes += backing(v, work)?;
            }
            row.push(scalar);
        }
        self.rows.append(row.into_iter())
    }
}
