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

use super::{ScalarRetentionAllocation, ScalarRetentionAllocator, Work, internal};
use arrow::{
    array::{
        Array, ArrayData, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, DictionaryArray,
        FixedSizeBinaryArray, GenericStringArray, Int32Array, LargeBinaryArray, LargeStringArray,
        OffsetSizeTrait, StringArray, StringViewArray, make_array,
    },
    buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer},
    datatypes::DataType,
};
use novarocks_functions::{KernelFailure, RowDataError};
use novarocks_scalar_types::ExpressionUseId;
use std::{
    alloc::Layout,
    ptr::{self, NonNull},
    slice,
    sync::{Arc, Weak},
};

/// Optional storage across genuine input batches. All data retained by this
/// table, including structural growth, is allocated by the original Work.
#[derive(Default)]
pub(super) struct DictionaryCache {
    allocator: Option<Arc<dyn ScalarRetentionAllocator>>,
    entries: FundedVec<(ExpressionUseId, SourceCache)>,
}

struct SourceCache {
    source: Weak<dyn Array>,
    observation: Observation,
    slots: Option<FundedVec<Option<CachedValue>>>,
    frozen: Option<ArrayRef>,
    remaining: usize,
    utf8_bytes: u128,
    nulls: usize,
    unrepresentable: bool,
}

#[derive(Default)]
struct Observation {
    batches: FundedVec<(Weak<()>, FundedVec<usize>)>,
    seen: usize,
    independent: u8,
}

enum CachedValue {
    Null,
    Empty,
    Bytes(ScalarRetentionAllocation, usize),
}

impl CachedValue {
    fn try_copy(
        bytes: Option<&[u8]>,
        allocator: &Arc<dyn ScalarRetentionAllocator>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Option<Self>, KernelFailure> {
        let Some(bytes) = bytes else {
            return Ok(Some(Self::Null));
        };
        if bytes.is_empty() {
            return Ok(Some(Self::Empty));
        }
        let layout =
            Layout::array::<u8>(bytes.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
        work.flush()?;
        let Some(allocation) = ScalarRetentionAllocation::try_new(allocator, layout)? else {
            return Ok(None);
        };
        // Copy in the same observation quanta as other large scalar work.
        for (block, bytes) in bytes.chunks(64 * 1024).enumerate() {
            work.step()?;
            // SAFETY: destination is a fresh allocation of the complete size.
            unsafe {
                ptr::copy_nonoverlapping(
                    bytes.as_ptr(),
                    allocation.as_ptr().as_ptr().add(block * 64 * 1024),
                    bytes.len(),
                );
            }
        }
        Ok(Some(Self::Bytes(allocation, bytes.len())))
    }

    fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Null => None,
            Self::Empty => Some(&[]),
            Self::Bytes(allocation, size) => {
                // SAFETY: the entire independent allocation was initialized.
                Some(unsafe { slice::from_raw_parts(allocation.as_ptr().as_ptr(), *size) })
            }
        }
    }
}

pub(super) struct Probe {
    occurrence: ExpressionUseId,
    rows: FundedVec<DemandRow>,
    computed: FundedVec<ComputedRow>,
    complete_bottom: Option<FundedVec<DemandKey>>,
    borrowed_keys: Option<Int32Array>,
}

struct DemandRow {
    key: Option<usize>,
    computed: Option<usize>,
}

struct ComputedRow {
    key: Option<usize>,
    first_ordinal: usize,
}

#[derive(Clone, Copy)]
struct DemandKey {
    key: usize,
    computed: Option<usize>,
}

fn sort_demand(
    keys: &mut [DemandKey],
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<(), KernelFailure> {
    const INLINE_SORT: usize = 512;
    if keys.len() <= INLINE_SORT {
        keys.sort_unstable_by_key(|entry| entry.key);
        return work.step();
    }
    let mut sift_down = |keys: &mut [DemandKey], mut root: usize| -> Result<(), KernelFailure> {
        while root < keys.len() / 2 {
            let mut child = 2 * root + 1;
            if child + 1 < keys.len() && keys[child].key < keys[child + 1].key {
                child += 1;
            }
            work.step()?;
            if keys[root].key >= keys[child].key {
                break;
            }
            keys.swap(root, child);
            root = child;
        }
        Ok(())
    };
    for root in (0..keys.len() / 2).rev() {
        sift_down(keys, root)?;
    }
    for end in (1..keys.len()).rev() {
        keys.swap(0, end);
        sift_down(&mut keys[..end], 0)?;
    }
    Ok(())
}

pub(super) enum Completed {
    Ordinary(ArrayRef, Box<[RowDataError]>),
    Dictionary(ArrayRef),
}

impl DictionaryCache {
    pub(super) fn has_allocator(&self) -> bool {
        self.allocator.is_some()
    }

    pub(super) fn install(&mut self, allocator: Arc<dyn ScalarRetentionAllocator>) {
        self.allocator = Some(allocator);
    }

    pub(super) fn clear(&mut self) {
        self.entries = FundedVec::default();
        self.allocator = None;
    }

    pub(super) fn release_inactive(&mut self) {
        let mut index = 0;
        while index < self.entries.len() {
            if self.entries.as_slice()[index].1.source.strong_count() == 0 {
                self.entries.swap_remove(index);
            } else {
                index += 1;
            }
        }
        if self.entries.len() == 0 {
            self.entries = FundedVec::default();
        }
    }

    pub(super) fn probe(
        &mut self,
        occurrence: ExpressionUseId,
        source: Weak<dyn Array>,
        source_len: usize,
        batch: &Weak<()>,
        rows: impl ExactSizeIterator<Item = usize>,
        mut source_key: impl FnMut(usize) -> Result<Option<usize>, KernelFailure>,
        may_freeze_current_demand: bool,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Option<Probe>, KernelFailure> {
        let Some(allocator) = &self.allocator else {
            return Ok(None);
        };
        let mut demand = FundedVec::default();
        if !demand.try_reserve(rows.len(), allocator, work)? {
            return Ok(None);
        }
        let mut has_key = false;
        for row in rows {
            let key = source_key(row)?;
            has_key |= key.is_some();
            demand.push(DemandRow {
                key,
                computed: None,
            });
            work.step()?;
        }
        if !has_key {
            return Ok(None);
        }
        let index = self
            .entries
            .as_slice()
            .iter()
            .position(|(id, _)| *id == occurrence);
        let state = if let Some(index) = index {
            let state = &mut self.entries.as_mut_slice()[index].1;
            if !Weak::ptr_eq(&state.source, &source) {
                *state = SourceCache::new(source, source_len);
            }
            state
        } else {
            if !self
                .entries
                .try_reserve(self.entries.len() + 1, allocator, work)?
            {
                return Ok(None);
            }
            self.entries
                .push((occurrence, SourceCache::new(source, source_len)));
            &mut self.entries.as_mut_slice().last_mut().unwrap().1
        };
        let mut keys = FundedVec::default();
        let mut uncovered = 0;
        let mut null_keys = 0;
        for row in demand.as_slice() {
            match row.key {
                Some(key) if !state.covered(key) => uncovered += 1,
                Some(_) => {}
                None => null_keys += 1,
            }
            work.step()?;
        }
        if uncovered != 0 {
            if !keys.try_reserve(uncovered, allocator, work)? {
                return Ok(None);
            }
            for row in demand.as_slice() {
                if let Some(key) = row.key
                    && !state.covered(key)
                {
                    keys.push(DemandKey {
                        key,
                        computed: None,
                    });
                }
                work.step()?;
            }
            sort_demand(keys.as_mut_slice(), work)?;
            let mut unique = 0;
            for index in 0..keys.len() {
                let cells = keys.as_mut_slice();
                if unique == 0 || cells[unique - 1].key != cells[index].key {
                    cells[unique] = cells[index];
                    unique += 1;
                }
                work.step()?;
            }
            keys.truncate(unique);
        }
        let needs_observation = state.slots.is_none() && state.frozen.is_none();
        let covers_bottom = if needs_observation {
            if !state
                .observation
                .observe(batch, keys.as_slice(), source_len, allocator, work)?
            {
                return Ok(None);
            }
            // Every bottom item already belongs to the validated selection.
            // The funded demand index can also construct the result bottom.
            may_freeze_current_demand && !state.unrepresentable && keys.len() == source_len
        } else {
            false
        };
        let mut computed = FundedVec::default();
        if !computed.try_reserve(keys.len() + null_keys, allocator, work)? {
            return Ok(None);
        }
        if needs_observation && !covers_bottom {
            let mut slots = FundedVec::default();
            if !slots.try_reserve(source_len, allocator, work)? {
                return Ok(None);
            }
            for _ in 0..source_len {
                slots.push(None);
                work.step()?;
            }
            state.observation = Observation::default();
            state.slots = Some(slots);
        }
        for (ordinal, row) in demand.as_mut_slice().iter_mut().enumerate() {
            let key = row.key;
            let mut add_compute = || {
                let position = computed.len();
                computed.push(ComputedRow {
                    key,
                    first_ordinal: ordinal,
                });
                position
            };
            row.computed = match key {
                Some(key) if state.covered(key) => None,
                Some(key) => {
                    let index = keys
                        .as_slice()
                        .binary_search_by_key(&key, |entry| entry.key)
                        .expect("uncovered original key is in the demand index");
                    Some(
                        *keys.as_mut_slice()[index]
                            .computed
                            .get_or_insert_with(add_compute),
                    )
                }
                None => Some(add_compute()),
            };
            work.step()?;
        }
        Ok(Some(Probe {
            occurrence,
            rows: demand,
            computed,
            complete_bottom: covers_bottom.then_some(keys),
            borrowed_keys: None,
        }))
    }

    pub(super) fn finish(
        &mut self,
        probe: Probe,
        computed: &ArrayRef,
        errors: &[RowDataError],
        result_type: &novarocks_functions::FunctionValueType,
        allow_dictionary: bool,
        ordinary_allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Completed, KernelFailure> {
        let state = &mut self
            .entries
            .as_mut_slice()
            .iter_mut()
            .find(|(id, _)| *id == probe.occurrence)
            .ok_or_else(|| internal("missing original dictionary occurrence"))?
            .1;
        let mut errors_in_order = errors.iter().peekable();
        let computed_array = computed;
        let computed = ScalarValues::try_new(computed_array)?;
        let allocator = self.allocator.as_ref().unwrap();
        let carrier = result_type.data_type();
        if let Some(bottom) = &probe.complete_bottom
            && errors.is_empty()
        {
            let bottom = bottom
                .as_slice()
                .iter()
                .map(|key| computed.bytes(key.computed.expect("complete bottom key was demanded")));
            let mut bytes = 0;
            let mut nulls = 0;
            for value in bottom.clone() {
                bytes += value.map_or(0, |value| value.len() as u128);
                nulls += usize::from(value.is_none());
                work.step()?;
            }
            if fits_frozen_offsets(carrier, bytes) {
                state.frozen =
                    freeze_for_carrier(carrier, bottom, bytes as usize, nulls, allocator, work)?;
            } else {
                // Subsequent demands can populate and use the per-key cache.
                state.unrepresentable = true;
            }
            if state.frozen.is_some() {
                state.observation = Observation::default();
                state.remaining = 0;
            }
        }
        if let Some(slots) = state.slots.as_mut() {
            let slots = slots.as_mut_slice();
            for (row, ComputedRow { key, .. }) in probe.computed.as_slice().iter().enumerate() {
                work.step()?;
                if errors_in_order
                    .next_if(|error| error.selected_ordinal() == row)
                    .is_some()
                {
                    continue;
                }
                if let Some(key) = key
                    && slots[*key].is_none()
                    && let Some(value) =
                        CachedValue::try_copy(computed.bytes(row), allocator, work)?
                {
                    let bytes = value.as_bytes();
                    if is_text(result_type.data_type()) {
                        state.utf8_bytes += bytes.map_or(0, |value| value.len() as u128);
                        state.nulls += usize::from(bytes.is_none());
                    }
                    slots[*key] = Some(value);
                    state.remaining -= 1;
                }
            }
        }
        state.try_freeze(carrier, allocator, work)?;
        let frozen = state
            .frozen
            .as_ref()
            .map(ScalarValues::try_new)
            .transpose()?;
        if allow_dictionary
            && let Some(values) = &state.frozen
            && errors.is_empty()
            && let Some(array) =
                probe.try_publish(values, &computed, result_type.nullable(), allocator, work)?
        {
            return Ok(Completed::Dictionary(array));
        }
        if probe.computed.len() == probe.rows.len() {
            return Ok(Completed::Ordinary(computed_array.clone(), errors.into()));
        }
        let mut remapped_errors = Vec::new();
        let error = |position| {
            errors
                .binary_search_by_key(&position, RowDataError::selected_ordinal)
                .ok()
                .map(|index| &errors[index])
        };
        if !errors.is_empty() {
            for (ordinal, row) in probe.rows.as_slice().iter().enumerate() {
                if let Some(error) = row.computed.and_then(error) {
                    remapped_errors
                        .try_reserve(1)
                        .map_err(|_| KernelFailure::ResourceExhausted)?;
                    remapped_errors.push(error.with_selected_ordinal(ordinal));
                }
                work.step()?;
            }
        }
        let output = probe.rows.as_slice().iter().map(|row| match row.computed {
            Some(position) if error(position).is_some() => None,
            Some(position) => computed.bytes(position),
            None => {
                let key = row.key.expect("a cached row has an original key");
                match &frozen {
                    Some(values) => values.bytes(key),
                    None => state.slots.as_ref().unwrap().as_slice()[key]
                        .as_ref()
                        .unwrap()
                        .as_bytes(),
                }
            }
        });
        let array = materialize_values(carrier, output, ordinary_allocator, work)?;
        Ok(Completed::Ordinary(
            array,
            remapped_errors.into_boxed_slice(),
        ))
    }
}

impl SourceCache {
    fn new(source: Weak<dyn Array>, len: usize) -> Self {
        Self {
            source,
            observation: Observation::default(),
            slots: None,
            frozen: None,
            remaining: len,
            utf8_bytes: 0,
            nulls: 0,
            unrepresentable: false,
        }
    }

    fn covered(&self, key: usize) -> bool {
        self.frozen.is_some()
            || self
                .slots
                .as_ref()
                .is_some_and(|slots| slots.as_slice()[key].is_some())
    }

    fn try_freeze(
        &mut self,
        carrier: &DataType,
        allocator: &Arc<dyn ScalarRetentionAllocator>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        if !is_text(carrier) || self.remaining != 0 || self.frozen.is_some() || self.unrepresentable
        {
            return Ok(());
        }
        if !fits_frozen_offsets(carrier, self.utf8_bytes) {
            self.unrepresentable = true;
            return Ok(());
        }
        let slots = self.slots.as_ref().unwrap().as_slice();
        let bytes = self.utf8_bytes as usize;
        let values = slots
            .iter()
            .map(|value| value.as_ref().expect("complete coverage").as_bytes());
        let frozen = freeze_for_carrier(carrier, values, bytes, self.nulls, allocator, work)?;
        if let Some(frozen) = frozen {
            self.frozen = Some(frozen);
            self.slots = None;
        }
        Ok(())
    }
}

fn freeze_for_carrier<'a>(
    carrier: &DataType,
    values: impl ExactSizeIterator<Item = Option<&'a [u8]>>,
    bytes: usize,
    nulls: usize,
    allocator: &Arc<dyn ScalarRetentionAllocator>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<Option<ArrayRef>, KernelFailure> {
    if carrier == &DataType::LargeUtf8 {
        freeze::<i64>(values, bytes, nulls, allocator, work)
    } else {
        freeze::<i32>(values, bytes, nulls, allocator, work)
    }
}

fn fits_frozen_offsets(carrier: &DataType, bytes: u128) -> bool {
    let maximum = if carrier == &DataType::LargeUtf8 {
        (i64::MAX as u128).min(isize::MAX as u128)
    } else {
        i32::MAX as u128
    };
    bytes <= maximum
}

fn freeze<'a, O: OffsetSizeTrait>(
    values: impl ExactSizeIterator<Item = Option<&'a [u8]>>,
    bytes: usize,
    nulls: usize,
    allocator: &Arc<dyn ScalarRetentionAllocator>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<Option<ArrayRef>, KernelFailure> {
    let rows = values.len();
    let Some(offset_count) = rows.checked_add(1) else {
        return Ok(None);
    };
    let Ok(offsets) = Layout::array::<O>(offset_count) else {
        return Ok(None);
    };
    let validity_bytes = if nulls == 0 { 0 } else { rows.div_ceil(8) };
    let Some(total) = offsets
        .size()
        .checked_add(bytes)
        .and_then(|size| size.checked_add(validity_bytes))
    else {
        return Ok(None);
    };
    let Ok(layout) = Layout::from_size_align(total, offsets.align()) else {
        return Ok(None);
    };
    work.flush()?;
    let Some(allocation) = ScalarRetentionAllocation::try_new(allocator, layout)? else {
        return Ok(None);
    };
    let base = allocation.as_ptr().as_ptr();
    let mut cursor = 0;
    // SAFETY: the three disjoint regions were sized together; each element
    // in the offsets, body, and validity is initialized before publication.
    unsafe {
        base.cast::<O>().write(O::usize_as(0));
        let body = base.add(offsets.size());
        let validity = body.add(bytes);
        for start in (0..validity_bytes).step_by(64 * 1024) {
            work.step()?;
            validity
                .add(start)
                .write_bytes(0, (validity_bytes - start).min(64 * 1024));
        }
        for (row, value) in values.enumerate() {
            work.step()?;
            if let Some(bytes) = value {
                for block in bytes.chunks(64 * 1024) {
                    work.step()?;
                    ptr::copy_nonoverlapping(block.as_ptr(), body.add(cursor), block.len());
                    cursor += block.len();
                }
                if validity_bytes != 0 {
                    let entry = validity.add(row / 8);
                    *entry |= 1 << (row % 8);
                }
            }
            base.cast::<O>().add(row + 1).write(O::usize_as(cursor));
        }
    }
    debug_assert_eq!(cursor, bytes);
    work.flush()?;
    // SAFETY: only immutable initialized bytes are passed to Arrow; all
    // slices share the same original retained allocation and its refund.
    let backing = unsafe { allocation.into_arrow_buffer() };
    let values = backing.slice_with_length(offsets.size(), bytes);
    // SAFETY: each offset was initialized from the checked monotonic cursor.
    let offsets =
        unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::new(backing.clone(), 0, offset_count)) };
    let validity = (nulls != 0).then(|| {
        let start = backing.len() - validity_bytes;
        let bits = backing.slice_with_length(start, validity_bytes);
        // SAFETY: the caller counted NULLs in the same immutable values.
        unsafe { NullBuffer::new_unchecked(BooleanBuffer::new(bits, 0, rows), nulls) }
    });
    // SAFETY: text carriers preserve the exact bytes of checked strings; the
    // layout, monotonic offsets and bitmap were authored above.
    let array = unsafe { GenericStringArray::<O>::new_unchecked(offsets, values, validity) };
    Ok(Some(Arc::new(array)))
}

impl Observation {
    fn observe(
        &mut self,
        batch: &Weak<()>,
        keys: &[DemandKey],
        source_len: usize,
        allocator: &Arc<dyn ScalarRetentionAllocator>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<bool, KernelFailure> {
        let promoted = |state: &Self| state.independent == 2 && state.seen == source_len;
        if promoted(self) {
            return Ok(true);
        }
        let mut index = 0;
        while index < self.batches.len() {
            if self.batches.as_slice()[index].0.strong_count() == 0 {
                self.batches.swap_remove(index);
            } else {
                index += 1;
            }
            work.step()?;
        }
        let existing = self
            .batches
            .as_slice()
            .iter()
            .position(|(id, _)| Weak::ptr_eq(id, batch));
        let previous =
            existing.map_or(&[][..], |index| self.batches.as_slice()[index].1.as_slice());
        let mut additional = 0;
        for entry in keys {
            additional += usize::from(previous.binary_search(&entry.key).is_err());
            work.step()?;
        }
        let seen = self.seen.saturating_add(additional).min(source_len);
        let independent = (self.independent + u8::from(existing.is_none())).min(2);
        if independent == 2 && seen == source_len {
            self.seen = seen;
            self.independent = independent;
            self.batches = FundedVec::default();
            return Ok(true);
        }
        if additional == 0 {
            return Ok(false);
        }
        let mut updated = FundedVec::default();
        if !updated.try_reserve(previous.len() + additional, allocator, work)? {
            return Ok(false);
        }
        let mut prior = previous.iter().copied().peekable();
        for &DemandKey { key, .. } in keys {
            while let Some(value) = prior.next_if(|value| *value < key) {
                updated.push(value);
                work.step()?;
            }
            let _ = prior.next_if_eq(&key);
            updated.push(key);
            work.step()?;
        }
        for value in prior {
            updated.push(value);
            work.step()?;
        }
        if let Some(index) = existing {
            self.batches.as_mut_slice()[index].1 = updated;
        } else if self
            .batches
            .try_reserve(self.batches.len() + 1, allocator, work)?
        {
            self.batches.push((batch.clone(), updated));
        } else {
            return Ok(false);
        }
        self.seen = seen;
        self.independent = independent;
        Ok(false)
    }
}

impl Probe {
    pub(super) fn borrow_complete_keys(&mut self, keys: &Int32Array, rows: &super::Positions) {
        if keys.len() == rows.len() && matches!(rows, super::Positions::All(_)) {
            self.borrowed_keys = Some(keys.clone());
        }
    }

    pub(super) fn first_ordinals(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.computed.as_slice().iter().map(|row| row.first_ordinal)
    }

    pub(super) fn first_error(&self, errors: &[RowDataError]) -> Option<RowDataError> {
        errors.first().map(|error| {
            error.with_selected_ordinal(
                self.computed.as_slice()[error.selected_ordinal()].first_ordinal,
            )
        })
    }

    fn try_publish(
        &self,
        values: &ArrayRef,
        computed: &ScalarValues<'_>,
        nullable: bool,
        allocator: &Arc<dyn ScalarRetentionAllocator>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Option<ArrayRef>, KernelFailure> {
        let mut nulls = 0;
        for row in self.rows.as_slice() {
            let key = row.key;
            if key.is_none()
                && computed
                    .bytes(row.computed.expect("null key was demanded"))
                    .is_some()
            {
                return Ok(None);
            }
            if !nullable && key.is_none_or(|key| values.is_null(key)) {
                return Err(internal(
                    "non-null compiled root returned a successful SQL NULL",
                ));
            }
            nulls += usize::from(key.is_none());
            work.step()?;
        }
        work.flush()?;
        let keys = if let Some(keys) = self.borrowed_keys.as_ref() {
            keys.clone()
        } else if let Some(keys) = self.rebuild_keys(nulls, allocator, work)? {
            keys
        } else {
            return Ok(None);
        };
        // SAFETY: the keys come from the source dictionary, whose checked
        // constructor bound them to the domain of its values. Selection and
        // reordering keep each key, and `values` has one result for every
        // position of that domain. A NULL slot is never followed.
        let result = unsafe { DictionaryArray::new_unchecked(keys, values.clone()) };
        Ok(Some(Arc::new(result)))
    }

    fn rebuild_keys(
        &self,
        nulls: usize,
        allocator: &Arc<dyn ScalarRetentionAllocator>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Option<Int32Array>, KernelFailure> {
        let rows = self.rows.len();
        let validity_bytes = if nulls == 0 { 0 } else { rows.div_ceil(8) };
        let Ok(keys_layout) = Layout::array::<i32>(rows) else {
            return Ok(None);
        };
        let Some(total) = keys_layout.size().checked_add(validity_bytes) else {
            return Ok(None);
        };
        let Ok(layout) = Layout::from_size_align(total, keys_layout.align()) else {
            return Ok(None);
        };
        let Some(allocation) = ScalarRetentionAllocation::try_new(allocator, layout)? else {
            return Ok(None);
        };
        let base = allocation.as_ptr().as_ptr();
        // SAFETY: the initialized keys and validity occupy disjoint, sized
        // regions of this fresh allocation.
        unsafe {
            let validity = base.add(keys_layout.size());
            for start in (0..validity_bytes).step_by(64 * 1024) {
                work.step()?;
                validity
                    .add(start)
                    .write_bytes(0, (validity_bytes - start).min(64 * 1024));
            }
            for (index, row) in self.rows.as_slice().iter().enumerate() {
                let key = row.key.map(i32::try_from).transpose().map_err(|_| {
                    internal("dictionary result key exceeds the original Int32 domain")
                })?;
                if key.is_some() && validity_bytes != 0 {
                    *validity.add(index / 8) |= 1 << (index % 8);
                }
                base.cast::<i32>().add(index).write(key.unwrap_or_default());
                work.step()?;
            }
        }
        work.flush()?;
        // SAFETY: all backing bytes were initialized above; the bitmap was
        // populated from exactly the key validity already counted.
        let backing = unsafe { allocation.into_arrow_buffer() };
        let validity = (nulls != 0).then(|| unsafe {
            let bits = backing.slice_with_length(keys_layout.size(), validity_bytes);
            NullBuffer::new_unchecked(BooleanBuffer::new(bits, 0, rows), nulls)
        });
        Ok(Some(Int32Array::new(
            ScalarBuffer::new(backing, 0, rows),
            validity,
        )))
    }
}

pub(super) fn supports(carrier: &DataType) -> bool {
    is_text(carrier)
        || matches!(
            carrier,
            DataType::Null
                | DataType::Boolean
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        )
        || fixed_width(carrier).is_some()
}

pub(super) fn is_text(carrier: &DataType) -> bool {
    matches!(
        carrier,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn fixed_width(carrier: &DataType) -> Option<usize> {
    match carrier {
        DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
        _ => carrier.primitive_width(),
    }
}

enum ScalarValues<'a> {
    Null,
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    View(&'a StringViewArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    Boolean(&'a BooleanArray),
    FixedBinary(&'a FixedSizeBinaryArray),
    Fixed { data: ArrayData, width: usize },
}

impl<'a> ScalarValues<'a> {
    fn try_new(array: &'a ArrayRef) -> Result<Self, KernelFailure> {
        let typed = array.as_any();
        let mismatch =
            || internal("dictionary reuse result differs from its checked scalar carrier");
        Ok(match array.data_type() {
            DataType::Utf8 => Self::Utf8(typed.downcast_ref().ok_or_else(mismatch)?),
            DataType::LargeUtf8 => Self::LargeUtf8(typed.downcast_ref().ok_or_else(mismatch)?),
            DataType::Utf8View => Self::View(typed.downcast_ref().ok_or_else(mismatch)?),
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Boolean(typed.downcast_ref().ok_or_else(mismatch)?),
            DataType::Binary => Self::Binary(typed.downcast_ref().ok_or_else(mismatch)?),
            DataType::LargeBinary => Self::LargeBinary(typed.downcast_ref().ok_or_else(mismatch)?),
            DataType::BinaryView => Self::BinaryView(typed.downcast_ref().ok_or_else(mismatch)?),
            DataType::FixedSizeBinary(_) => {
                Self::FixedBinary(typed.downcast_ref().ok_or_else(mismatch)?)
            }
            carrier => Self::Fixed {
                data: array.to_data(),
                width: fixed_width(carrier).ok_or_else(mismatch)?,
            },
        })
    }

    fn bytes(&self, row: usize) -> Option<&[u8]> {
        match self {
            Self::Null => None,
            Self::Utf8(array) => (!array.is_null(row)).then(|| array.value(row).as_bytes()),
            Self::LargeUtf8(array) => (!array.is_null(row)).then(|| array.value(row).as_bytes()),
            Self::View(array) => (!array.is_null(row)).then(|| array.value(row).as_bytes()),
            Self::Binary(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::LargeBinary(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::BinaryView(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::FixedBinary(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::Boolean(array) => {
                (!array.is_null(row)).then(|| if array.value(row) { &[1][..] } else { &[0][..] })
            }
            Self::Fixed { data, width } => (!data.is_null(row)).then(|| {
                let start = (data.offset() + row) * width;
                &data.buffers()[0].as_slice()[start..start + width]
            }),
        }
    }

    #[cfg(test)]
    fn text(&self, row: usize) -> Option<&str> {
        self.bytes(row)
            .map(|bytes| std::str::from_utf8(bytes).unwrap())
    }
}

fn materialize_values<'a>(
    carrier: &DataType,
    values: impl ExactSizeIterator<Item = Option<&'a [u8]>> + Clone,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<ArrayRef, KernelFailure> {
    use novarocks_functions::selected_copy::{ByteCopyValue, copy_owned_byte_rows_in};
    if is_text(carrier)
        || matches!(
            carrier,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
    {
        work.flush()?;
        let text = is_text(carrier);
        return copy_owned_byte_rows_in(
            carrier,
            values.map(|value| match value {
                Some(bytes) if text => {
                    // SAFETY: these bytes came from an admitted text array or
                    // its unchanged, independently owned cached copy.
                    ByteCopyValue::Text(unsafe { std::str::from_utf8_unchecked(bytes) })
                }
                Some(bytes) => ByteCopyValue::Binary(bytes),
                None => ByteCopyValue::Null,
            }),
            allocator,
            work.control,
        );
    }
    let len = values.len();
    if carrier == &DataType::Null {
        return Ok(arrow::array::new_null_array(carrier, len));
    }
    materialize_fixed_values(carrier, values, allocator, work)
}

fn materialize_fixed_values<'a>(
    carrier: &DataType,
    values: impl ExactSizeIterator<Item = Option<&'a [u8]>> + Clone,
    allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<ArrayRef, KernelFailure> {
    use novarocks_functions::{
        SourceBackingOwner,
        opaque_memory::OpaqueRetainedCharge,
        retain_source_backing,
        selected_copy::{CopyConstructionError, preflight_arrow_node_structure_construction},
    };
    use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};

    let len = values.len();
    let boolean = carrier == &DataType::Boolean;
    let width = if boolean {
        0
    } else {
        fixed_width(carrier)
            .ok_or_else(|| internal("dictionary reuse cannot materialize its result carrier"))?
    };
    let payload_bytes = if boolean {
        len.div_ceil(8)
    } else {
        len.checked_mul(width)
            .ok_or(KernelFailure::ResourceExhausted)?
    };
    let mut nulls = 0;
    for value in values.clone() {
        nulls += usize::from(value.is_none());
        work.step()?;
    }
    let validity_bytes = if nulls == 0 { 0 } else { len.div_ceil(8) };
    let charge = if let Some(host) = allocator {
        let mut charge = OpaqueRetainedCharge::try_new(host.clone())?;
        let extent = std::cell::Cell::new(
            payload_bytes
                .checked_add(validity_bytes)
                .ok_or(KernelFailure::ResourceExhausted)?,
        );
        let add = |bytes| {
            extent.set(
                extent
                    .get()
                    .checked_add(bytes)
                    .ok_or(KernelFailure::ResourceExhausted)?,
            );
            Ok(())
        };
        let mut layout = |layout: Layout| add(layout.size());
        let mut opaque = add;
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut layout, &mut opaque);
        preflight_arrow_node_structure_construction(
            carrier,
            nulls != 0,
            &mut creation,
            &mut |boundary| if boundary { work.flush() } else { work.step() },
        )
        .map_err(|error| match error {
            CopyConstructionError::Copy(error) => error.into_kernel(),
            CopyConstructionError::Creator(error) => error,
            CopyConstructionError::Resource(error) => KernelFailure::from_domain(error),
        })?;
        let mut admitted = charge.reserve_operation(extent.get())?;
        charge.reconcile_under_reservation(extent.get(), &mut admitted)?;
        Some((host, charge))
    } else {
        None
    };
    work.flush()?;
    let mut payload = super::mapped::buffer::<u8>(payload_bytes)?;
    let mut validity = super::mapped::buffer::<u8>(validity_bytes)?;
    for bytes in 0..validity_bytes.div_ceil(64 * 1024) {
        work.step()?;
        validity.resize(((bytes + 1) * 64 * 1024).min(validity_bytes), 0);
    }
    if boolean {
        for bytes in 0..payload_bytes.div_ceil(64 * 1024) {
            work.step()?;
            payload.resize(((bytes + 1) * 64 * 1024).min(payload_bytes), 0);
        }
    }
    for (row, value) in values.enumerate() {
        work.step()?;
        let bit = 1 << (row % 8);
        if let Some(bytes) = value {
            if validity_bytes != 0 {
                validity[row / 8] |= bit;
            }
            if boolean {
                if bytes[0] != 0 {
                    payload[row / 8] |= bit;
                }
            } else {
                for block in bytes.chunks(64 * 1024) {
                    work.step()?;
                    payload.extend_from_slice(block);
                }
            }
        } else if !boolean {
            let mut remaining = width;
            while remaining != 0 {
                work.step()?;
                let block = remaining.min(64 * 1024);
                payload.resize(payload.len() + block, 0);
                remaining -= block;
            }
        }
    }
    let nulls = (nulls != 0).then(|| {
        // SAFETY: the bitmap was initialized with exactly the counted NULLs.
        unsafe { NullBuffer::new_unchecked(BooleanBuffer::new(validity.into(), 0, len), nulls) }
    });
    work.flush()?;
    let data = ArrayData::builder(carrier.clone())
        .len(len)
        .add_buffer(payload.into())
        .nulls(nulls)
        .build()
        .map_err(|_| internal("dictionary reuse reconstructed an invalid scalar array"))?;
    let array = make_array(data);
    work.flush()?;
    if let Some((host, charge)) = charge {
        let owner = SourceBackingOwner::try_from_owned(charge, host.clone(), work.control)?;
        retain_source_backing(array, &owner, work.control)
    } else {
        Ok(array)
    }
}

struct FundedVec<T> {
    allocation: Option<ScalarRetentionAllocation>,
    len: usize,
    capacity: usize,
    elements: std::marker::PhantomData<T>,
}

impl<T> Default for FundedVec<T> {
    fn default() -> Self {
        Self {
            allocation: None,
            len: 0,
            capacity: 0,
            elements: std::marker::PhantomData,
        }
    }
}

impl<T> FundedVec<T> {
    const fn len(&self) -> usize {
        self.len
    }

    fn pointer(&self) -> NonNull<T> {
        self.allocation
            .as_ref()
            .map_or_else(NonNull::dangling, |value| value.as_ptr().cast())
    }

    fn as_slice(&self) -> &[T] {
        // SAFETY: only the initialized prefix is visible; the empty pointer is aligned.
        unsafe { slice::from_raw_parts(self.pointer().as_ptr(), self.len) }
    }

    fn as_mut_slice(&mut self) -> &mut [T] {
        // SAFETY: &mut self grants exclusive access to the initialized prefix.
        unsafe { slice::from_raw_parts_mut(self.pointer().as_ptr(), self.len) }
    }

    fn try_reserve(
        &mut self,
        required: usize,
        allocator: &Arc<dyn ScalarRetentionAllocator>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<bool, KernelFailure> {
        if required <= self.capacity {
            return Ok(true);
        }
        let capacity = required.max(self.capacity.saturating_mul(2));
        let Ok(layout) = Layout::array::<T>(capacity) else {
            return Ok(false);
        };
        work.flush()?;
        let Some(allocation) = ScalarRetentionAllocation::try_new(allocator, layout)? else {
            return Ok(false);
        };
        let cells_per_block = (64 * 1024 / std::mem::size_of::<T>().max(1)).max(1);
        for offset in (0..self.len).step_by(cells_per_block) {
            work.step()?;
            // SAFETY: both buffers cover the initialized prefix. The old
            // backing retains ownership until the whole move succeeds.
            unsafe {
                ptr::copy_nonoverlapping(
                    self.pointer().as_ptr().add(offset),
                    allocation.as_ptr().cast::<T>().as_ptr().add(offset),
                    (self.len - offset).min(cells_per_block),
                );
            }
        }
        self.allocation = Some(allocation);
        self.capacity = capacity;
        Ok(true)
    }

    fn push(&mut self, value: T) {
        assert!(self.len < self.capacity);
        // SAFETY: one vacant place was reserved before this write.
        unsafe {
            self.pointer().as_ptr().add(self.len).write(value);
        }
        self.len += 1;
    }

    fn truncate(&mut self, len: usize) {
        assert!(len <= self.len);
        let tail = &mut self.as_mut_slice()[len..] as *mut [T];
        self.len = len;
        // SAFETY: the removed suffix was initialized and no longer belongs to the vector.
        unsafe { ptr::drop_in_place(tail) };
    }

    fn swap_remove(&mut self, index: usize) {
        assert!(index < self.len);
        self.len -= 1;
        // SAFETY: index was initialized. The last value moves into its slot
        // unless removing that last value. Only the removed value is dropped.
        unsafe {
            let cells = self.pointer().as_ptr();
            let value = cells.add(index).read();
            if index != self.len {
                cells.add(index).write(cells.add(self.len).read());
            }
            drop(value);
        }
    }
}

impl<T> Drop for FundedVec<T> {
    fn drop(&mut self) {
        // SAFETY: the initialized prefix belongs to the vector; the raw
        // allocation is released by its guard after the values are dropped.
        unsafe {
            ptr::drop_in_place(self.as_mut_slice());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_catalogue::{Collection, Temporal, Text, Value, installed};
    use crate::testkit::HarnessControl;
    use arrow::{array::DictionaryArray, datatypes::Int32Type};
    use novarocks_functions::FunctionValueType;
    use std::{
        alloc::{alloc, dealloc},
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    #[derive(Default)]
    struct TrackingAllocator {
        live: AtomicUsize,
        calls: AtomicUsize,
        refuse: AtomicBool,
    }

    // SAFETY: allocations delegate to the Rust system and release the same layout.
    unsafe impl ScalarRetentionAllocator for TrackingAllocator {
        fn try_allocate(&self, layout: Layout) -> Result<Option<NonNull<u8>>, KernelFailure> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.refuse.load(Ordering::Relaxed) {
                return Ok(None);
            }
            // SAFETY: tests request only nonempty valid layouts.
            let pointer =
                NonNull::new(unsafe { alloc(layout) }).ok_or(KernelFailure::ResourceExhausted)?;
            self.live.fetch_add(layout.size(), Ordering::Relaxed);
            Ok(Some(pointer))
        }
        unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
            self.live.fetch_sub(layout.size(), Ordering::Relaxed);
            // SAFETY: this is the allocation and layout originally granted.
            unsafe { dealloc(pointer.as_ptr(), layout) };
        }
    }

    fn input(values: Vec<Option<&str>>) -> ArrayRef {
        Arc::new(StringArray::from(values))
    }

    fn use_id() -> ExpressionUseId {
        ExpressionUseId::new(1)
    }

    fn work<'a>(control: &'a super::super::ObservedControl<'a>) -> Work<'a, 'static> {
        Work {
            control,
            pending: 0,
            scalar_host: None,
        }
    }

    fn observed() -> super::super::ObservedControl<'static> {
        super::super::ObservedControl {
            original: &HarnessControl,
            refused: AtomicBool::new(false),
            operation_aborted: AtomicBool::new(false),
        }
    }

    struct RetainingHost {
        allocator: Arc<TrackingAllocator>,
        calls: usize,
    }

    impl crate::ScalarCallHost for RetainingHost {
        type Refusal = std::convert::Infallible;

        fn begin_call(&mut self) {
            self.calls += 1;
        }

        fn run_admitted(
            &mut self,
            _phase: crate::ScalarCallPhase,
            _facts: crate::ScalarCallRequestFacts,
            body: &mut dyn FnMut() -> Result<(), crate::ScalarCallFailure<Self::Refusal>>,
        ) -> Result<(), crate::ScalarCallFailure<Self::Refusal>> {
            body()
        }

        fn open_retention(
            &mut self,
        ) -> Result<
            Option<Arc<dyn ScalarRetentionAllocator>>,
            crate::ScalarCallFailure<Self::Refusal>,
        > {
            Ok(Some(self.allocator.clone()))
        }

        fn callback_request_facts(
            &mut self,
            _allocator: Option<&Arc<dyn novarocks_functions::AggregateStateAllocator>>,
        ) -> Result<crate::ScalarCallRequestFacts, crate::ScalarCallFailure<Self::Refusal>>
        {
            Ok(crate::ScalarCallRequestFacts::default())
        }
    }

    #[test]
    fn actual_nested_projection_skips_inner_calls_after_full_hit() {
        check_cached_projection("reverse(upper(city))", ["OLSO", "SIRAP", "EMOR"], 2, 1);
    }

    #[test]
    fn projections_reuse_repeated_arguments_and_publish_the_same_dictionary() {
        check_cached_projection(
            "concat(city,city)",
            ["oslooslo", "parisparis", "romerome"],
            1,
            2,
        );
        check_cached_projection(
            "concat_ws(city,city,city)",
            ["oslooslooslo", "parisparisparis", "romeromerome"],
            1,
            3,
        );
        check_cached_projection("url_encode(city)", ["oslo", "paris", "rome"], 1, 1);
    }

    fn check_cached_projection(
        sql: &str,
        expected_bottom: [&str; 3],
        miss_calls: usize,
        slot_uses: usize,
    ) {
        use crate::testkit::{
            constant_policy,
            expression_text::{TextColumn, TextContext, type_expression_text},
        };
        use crate::{
            CompiledExpressionInstance, EvaluatedProjection, EvaluationBatch, EvaluationInput,
            ScopeLayouts,
        };
        use arrow::{datatypes::Schema, record_batch::RecordBatch};
        use novarocks_expression_types::{RootOrdinal, ValueId};
        use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};
        use novarocks_scalar_types::{
            CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, SemanticParameters,
        };

        let parameters = SemanticParameters::try_new([]).unwrap();
        let functions = installed(&[&Text]);
        let context = TextContext {
            functions: &functions,
            constant_policy: constant_policy(),
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            parameters: &parameters,
        };
        let text = type_expression_text(
            sql,
            &[TextColumn {
                name: "city".to_owned(),
                value: ValueId::new(1),
                value_type: FunctionValueType::new(DataType::Utf8View, false),
            }],
            &context,
            &HarnessControl,
        )
        .unwrap();
        let layout = text.layout().unwrap();
        let mut compilation =
            CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram).unwrap();
        let program = crate::compile_expr_set_pure(
            text.unit(),
            text.environment(),
            ScopeLayouts {
                ports: std::slice::from_ref(layout),
                all_ports: None,
            },
            constant_policy(),
            &functions,
            &mut compilation,
        )
        .unwrap();
        let mut evaluator =
            CompiledExpressionInstance::try_new(program, RootOrdinal::new(0), &HarnessControl)
                .unwrap();
        let values = input(vec![Some("oslo"), Some("paris"), Some("rome")]);
        let reads = Arc::new(AtomicUsize::new(0));
        evaluator.observe_slot_source(Arc::new({
            let reads = reads.clone();
            move |_| {
                reads.fetch_add(1, Ordering::Relaxed);
            }
        }));
        let mut host = RetainingHost {
            allocator: Arc::new(TrackingAllocator::default()),
            calls: 0,
        };
        let mut frozen = None;
        for (round, keys) in [[2, 0, 2], [0, 1, 1], [2, 0, 2], [1, 2, 1]]
            .into_iter()
            .enumerate()
        {
            let array =
                DictionaryArray::try_new(Int32Array::from(keys.to_vec()), values.clone()).unwrap();
            let schema = Arc::new(Schema::new(vec![
                layout
                    .schema()
                    .field(0)
                    .clone()
                    .with_data_type(array.data_type().clone()),
            ]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap();
            let batch = EvaluationBatch::new(EvaluationInput::Batch {
                batch: &batch,
                source: None,
            });
            let all = Selection::all(keys.len());
            let calls = host.calls;
            let previous_reads = reads.load(Ordering::Relaxed);
            let result = evaluator
                .evaluate_projection_on_batch(
                    &batch,
                    ScalarInvocationScope::new(all, all),
                    ScalarInvocationActivation::Activated,
                    &HarnessControl,
                    &mut host,
                )
                .unwrap();
            assert_eq!(host.calls - calls, if round == 3 { 0 } else { miss_calls });
            assert_eq!(
                reads.load(Ordering::Relaxed) - previous_reads,
                if round < 3 { slot_uses } else { 0 },
                "{sql} round {round}"
            );
            let expected = keys.map(|key| Some(expected_bottom[key as usize]));
            match result {
                EvaluatedProjection::ForwardedDictionary { .. } => {
                    panic!("a computed root cannot forward the original dictionary");
                }
                EvaluatedProjection::Ordinary(result) => {
                    assert!(round < 2);
                    let text = ScalarValues::try_new(result.values()).unwrap();
                    assert_eq!(std::array::from_fn(|i| text.text(i)), expected);
                    assert!(result.errors().is_empty());
                }
                EvaluatedProjection::Dictionary(array) => {
                    assert!(round >= 2);
                    let array = array
                        .as_any()
                        .downcast_ref::<DictionaryArray<Int32Type>>()
                        .unwrap();
                    let text = ScalarValues::try_new(array.values()).unwrap();
                    assert_eq!(array.keys().values().as_ref(), &keys);
                    assert_eq!(keys.map(|key| text.text(key as usize)), expected);
                    if let Some(previous) = frozen.replace(array.values().clone()) {
                        assert!(Arc::ptr_eq(&previous, array.values()));
                    }
                }
            }
        }
    }

    #[test]
    fn date_format_reuses_keys_and_scatters_failures_for_both_output_layouts() {
        use crate::evaluator::scalar_invocation::{LeafCallObservation, observe_calls};
        use novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT;
        use novarocks_functions::DataFailureReason;

        use crate::testkit::{
            constant_policy,
            expression_text::{
                TextColumn, TextContext, type_binary_call_with_result, type_expression_text,
            },
        };
        use crate::{
            CompiledExpressionInstance, EvaluatedProjection, EvaluationBatch, EvaluationInput,
            ScopeLayouts,
        };
        use arrow::{datatypes::Schema, record_batch::RecordBatch};
        use novarocks_expression_types::{RootOrdinal, ValueId};
        use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};
        use novarocks_scalar_types::{
            CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, SemanticParameters,
        };

        let parameters = SemanticParameters::try_new([]).unwrap();
        let functions = installed(&[&Temporal]);
        let context = TextContext {
            functions: &functions,
            constant_policy: constant_policy(),
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            parameters: &parameters,
        };

        let columns = [TextColumn {
            name: "fmt".to_owned(),
            value: ValueId::new(1),
            value_type: FunctionValueType::new(DataType::Utf8View, true),
        }];
        for output in [DataType::Utf8View, DataType::Utf8] {
            let text = if output == DataType::Utf8View {
                type_expression_text(
                    "date_format(TIMESTAMP '2024-01-01 00:00:00.000',fmt)",
                    &columns,
                    &context,
                    &HarnessControl,
                )
            } else {
                type_binary_call_with_result(
                    "date_format",
                    ["TIMESTAMP '2024-01-01 00:00:00.000'", "fmt"],
                    &FunctionValueType::new(output.clone(), true),
                    &columns,
                    &context,
                    &HarnessControl,
                )
            }
            .unwrap();
            let layout = text.layout().unwrap();
            let mut compilation =
                CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram).unwrap();
            let program = crate::compile_expr_set_pure(
                text.unit(),
                text.environment(),
                ScopeLayouts {
                    ports: std::slice::from_ref(layout),
                    all_ports: None,
                },
                constant_policy(),
                &functions,
                &mut compilation,
            )
            .unwrap();
            let call = &program.calls()[&program.roots()[0].use_id];
            let novarocks_functions::PreparedPureKernel::Scalar(kernel) = call.prepared() else {
                panic!("date_format must use a scalar kernel")
            };
            assert!(kernel.permits_selected_row_reuse());
            assert!(kernel.supports_scalar_broadcast(0) && kernel.supports_scalar_broadcast(1));
            let mut evaluator =
                CompiledExpressionInstance::try_new(program, RootOrdinal::new(0), &HarnessControl)
                    .unwrap();
            let mut host = RetainingHost {
                allocator: Arc::new(TrackingAllocator::default()),
                calls: 0,
            };
            let formats = [Some("%Y"), Some("AB%w"), None, Some("AB")];
            let keys = [0, 1, 0, 2, 3, 1, 2];
            for dictionary in [false, true] {
                let array: ArrayRef = if dictionary {
                    Arc::new(
                        DictionaryArray::try_new(
                            Int32Array::from(keys.to_vec()),
                            input(formats.to_vec()),
                        )
                        .unwrap(),
                    )
                } else {
                    Arc::new(StringViewArray::from(
                        keys.map(|key| formats[key as usize]).to_vec(),
                    ))
                };
                let schema = Arc::new(Schema::new(vec![
                    layout
                        .schema()
                        .field(0)
                        .clone()
                        .with_data_type(array.data_type().clone()),
                ]));
                let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
                let batch = EvaluationBatch::new(EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                });
                let all = Selection::all(keys.len());
                let (projection, calls) = observe_calls(|| {
                    evaluator
                        .evaluate_projection_on_batch(
                            &batch,
                            ScalarInvocationScope::new(all, all),
                            ScalarInvocationActivation::Activated,
                            &HarnessControl,
                            &mut host,
                        )
                        .unwrap()
                });
                let rows = calls
                    .into_iter()
                    .filter_map(|call| match call {
                        LeafCallObservation::Rows { actual, .. } => Some(actual),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    rows,
                    [if dictionary {
                        vec![0, 1, 4]
                    } else {
                        vec![0, 1, 2, 4, 5]
                    }]
                );
                let EvaluatedProjection::Ordinary(result) = projection else {
                    panic!("row errors prevent dictionary publication")
                };
                assert_eq!(result.values().data_type(), &output);
                let values = ScalarValues::try_new(result.values()).unwrap();
                assert_eq!(
                    std::array::from_fn(|i| values.text(i)),
                    [
                        Some("2024"),
                        None,
                        Some("2024"),
                        None,
                        Some("AB"),
                        None,
                        None
                    ]
                );
                assert_eq!(
                    result
                        .errors()
                        .iter()
                        .map(|e| e.selected_ordinal())
                        .collect::<Vec<_>>(),
                    [1, 5]
                );
                assert!(result.errors().iter().all(|e| e.reason() == DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)));
            }
        }
    }

    #[test]
    fn split_projection_restores_errors_at_repeated_dictionary_keys() {
        use crate::evaluator::scalar_invocation::{LeafCallObservation, observe_calls};
        use arrow::array::Int64Array;
        use novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT;
        use novarocks_functions::DataFailureReason;

        use crate::testkit::{
            constant_policy,
            expression_text::{TextColumn, TextContext, type_with_bigint},
        };
        use crate::{
            CompiledExpressionInstance, EvaluatedProjection, EvaluationBatch, EvaluationInput,
            ScopeLayouts,
        };
        use arrow::{datatypes::Schema, record_batch::RecordBatch};
        use novarocks_expression_types::{RootOrdinal, ValueId};
        use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};
        use novarocks_scalar_types::{
            CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, SemanticParameters,
        };

        let parameters = SemanticParameters::try_new([]).unwrap();
        let functions = installed(&[&Text, &Collection, &Value]);
        let context = TextContext {
            functions: &functions,
            constant_policy: constant_policy(),
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            parameters: &parameters,
        };
        // Keep both non-identity casts as negative controls.
        for (inner, reusable) in [
            ("cardinality(split('a,b',city))", true),
            ("cardinality(split('a,b',city,max_parts))", true),
            ("cardinality(split('a,b',city,2))", false),
            ("cardinality(split('a,b',city,BIGINT '2'))", false),
        ] {
            for caught in [false, true] {
                for dictionary in [false, true] {
                    let sql = if caught {
                        format!("TRY({inner})")
                    } else {
                        inner.to_owned()
                    };
                    let text = type_with_bigint(
                        &sql,
                        ("max_parts", 2),
                        &[TextColumn {
                            name: "city".to_owned(),
                            value: ValueId::new(1),
                            value_type: FunctionValueType::new(DataType::Utf8View, false),
                        }],
                        &context,
                        &HarnessControl,
                    )
                    .unwrap();
                    let layout = text.layout().unwrap();
                    let mut compilation =
                        CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram)
                            .unwrap();
                    let program = crate::compile_expr_set_pure(
                        text.unit(),
                        text.environment(),
                        ScopeLayouts {
                            ports: std::slice::from_ref(layout),
                            all_ports: None,
                        },
                        constant_policy(),
                        &functions,
                        &mut compilation,
                    )
                    .unwrap();
                    let mut evaluator = CompiledExpressionInstance::try_new(
                        program,
                        RootOrdinal::new(0),
                        &HarnessControl,
                    )
                    .unwrap();

                    let array: ArrayRef = if dictionary {
                        Arc::new(
                            DictionaryArray::try_new(
                                Int32Array::from(vec![0, 1, 0, 1, 2]),
                                input(vec![Some(","), Some(""), Some(";")]),
                            )
                            .unwrap(),
                        )
                    } else {
                        Arc::new(StringViewArray::from(vec![",", "", ",", "", ";"]))
                    };
                    let schema = Arc::new(Schema::new(vec![
                        layout
                            .schema()
                            .field(0)
                            .clone()
                            .with_data_type(array.data_type().clone()),
                    ]));
                    let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
                    let batch = EvaluationBatch::new(EvaluationInput::Batch {
                        batch: &batch,
                        source: None,
                    });
                    let mut host = RetainingHost {
                        allocator: Arc::new(TrackingAllocator::default()),
                        calls: 0,
                    };
                    let all = Selection::all(5);
                    let (projection, calls) = observe_calls(|| {
                        evaluator
                            .evaluate_projection_on_batch(
                                &batch,
                                ScalarInvocationScope::new(all, all),
                                ScalarInvocationActivation::Activated,
                                &HarnessControl,
                                &mut host,
                            )
                            .unwrap()
                    });
                    let EvaluatedProjection::Ordinary(result) = projection else {
                        panic!("expected materialized BIGINT")
                    };
                    let rows = calls
                        .into_iter()
                        .filter_map(|c| match c {
                            LeafCallObservation::Rows { actual, .. } => Some(actual),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    let expected = if dictionary && reusable {
                        vec![0, 1, 4]
                    } else {
                        vec![0, 1, 2, 3, 4]
                    };
                    assert_eq!(rows[0], expected, "{sql}, dictionary={dictionary}");
                    assert_eq!(
                        result
                            .values()
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .iter()
                            .collect::<Vec<_>>(),
                        [Some(2), None, Some(2), None, Some(1)]
                    );
                    if caught {
                        assert!(result.errors().is_empty());
                    } else {
                        assert_eq!(
                            result
                                .errors()
                                .iter()
                                .map(|err| err.selected_ordinal())
                                .collect::<Vec<_>>(),
                            [1, 3]
                        );
                        assert!(result.errors().iter().all(|err| err.reason()
                            == DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)));
                    }
                }
            }
        }
    }

    #[test]
    fn same_source_only_fills_uncovered_keys_and_publishes_one_frozen_bottom() {
        let tracking = Arc::new(TrackingAllocator::default());
        let mut cache = DictionaryCache::default();
        cache.install(tracking.clone());
        let source = input(vec![Some("oslo"), Some("paris"), Some("rome")]);
        let origin = Arc::downgrade(&source);
        let control = observed();
        let mut work = work(&control);
        let output_type = FunctionValueType::new(DataType::Utf8View, false);
        let mut dictionaries = Vec::new();
        for (index, (keys, expectations)) in [
            ([2, 0], None),
            ([0, 1], Some(vec![0, 1])),
            ([2, 0], Some(vec![2])),
            ([1, 2], Some(vec![])),
        ]
        .into_iter()
        .enumerate()
        {
            let batch = Arc::new(());
            let mut probe = cache
                .probe(
                    use_id(),
                    origin.clone(),
                    3,
                    &Arc::downgrade(&batch),
                    [0, 1].into_iter(),
                    |row| Ok(Some(keys[row])),
                    false,
                    &mut work,
                )
                .unwrap();
            assert_eq!(
                probe
                    .as_ref()
                    .map(|probe| probe.first_ordinals().map(|row| keys[row]).collect()),
                expectations
            );
            if let Some(probe) = probe.take() {
                let names = ["OSLO", "PARIS", "ROME"];
                let computed: ArrayRef = Arc::new(
                    probe
                        .first_ordinals()
                        .map(|row| Some(names[keys[row]]))
                        .collect::<StringViewArray>(),
                );
                match cache
                    .finish(probe, &computed, &[], &output_type, true, None, &mut work)
                    .unwrap()
                {
                    Completed::Dictionary(array) => {
                        let array = array
                            .as_any()
                            .downcast_ref::<DictionaryArray<Int32Type>>()
                            .unwrap();
                        assert_eq!(array.keys().values().as_ref(), &keys.map(|key| key as i32));
                        let values = array
                            .values()
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap();
                        assert_eq!(values.iter().collect::<Vec<_>>(), names.map(Some));
                        dictionaries.push(array.values().clone());
                    }
                    Completed::Ordinary(array, errors) => {
                        assert_eq!(index, 1);
                        let array = array.as_any().downcast_ref::<StringViewArray>().unwrap();
                        assert_eq!(
                            array.iter().collect::<Vec<_>>(),
                            vec![Some("OSLO"), Some("PARIS")]
                        );
                        assert!(errors.is_empty());
                    }
                }
            }
        }
        assert_eq!(dictionaries.len(), 2);
        assert!(Arc::ptr_eq(&dictionaries[0], &dictionaries[1]));
        drop(source);
        assert!(origin.upgrade().is_none());
        cache.clear();
        assert!(tracking.live.load(Ordering::Relaxed) > 0);
        let tail = dictionaries.pop().unwrap();
        drop(dictionaries);
        std::thread::scope(|scope| scope.spawn(move || drop(tail)).join().unwrap());
        assert_eq!(tracking.live.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn frozen_key_only_hits_the_offset_limit_when_actually_expanded() {
        use novarocks_failure_types::{
            FailureClass, FailureProjection, RepresentationBoundary, domain,
        };
        let source = input(vec![Some("source")]);
        let tracking = Arc::new(TrackingAllocator::default());
        let mut cache = DictionaryCache::default();
        cache.install(tracking.clone());
        let control = observed();
        let mut work = work(&control);
        let ordinary = Arc::new(crate::testkit::CountingAllocator::new(0));
        let host: Arc<dyn novarocks_functions::AggregateStateAllocator> = ordinary.clone();
        let output = FunctionValueType::new(DataType::Utf8, false);
        let first = Arc::new(());
        assert!(
            cache
                .probe(
                    use_id(),
                    Arc::downgrade(&source),
                    1,
                    &Arc::downgrade(&first),
                    [0].into_iter(),
                    |_| Ok(Some(0)),
                    true,
                    &mut work,
                )
                .unwrap()
                .is_none()
        );

        // One 1 MiB bottom value, 2048 equal keys. Keeping the dictionary
        // needs no ordinary allocation, while expansion would need 2 GiB.
        let payload = "a".repeat(1024 * 1024);
        let rows: Vec<_> = (0..2048).collect();
        for publish in [true, false] {
            let batch = Arc::new(());
            let probe = cache
                .probe(
                    use_id(),
                    Arc::downgrade(&source),
                    1,
                    &Arc::downgrade(&batch),
                    rows.iter().copied(),
                    |_| Ok(Some(0)),
                    true,
                    &mut work,
                )
                .unwrap()
                .unwrap();
            assert_eq!(probe.first_ordinals().len(), usize::from(publish));
            let computed = if publish {
                input(vec![Some(&payload)])
            } else {
                input(vec![])
            };
            let result = cache.finish(
                probe,
                &computed,
                &[],
                &output,
                publish,
                Some(&host),
                &mut work,
            );
            match result {
                Ok(Completed::Dictionary(array)) if publish => {
                    let array = array
                        .as_any()
                        .downcast_ref::<DictionaryArray<Int32Type>>()
                        .unwrap();
                    assert_eq!(array.len(), rows.len());
                    assert_eq!(array.values().len(), 1);
                    assert!(array.keys().values().iter().all(|&key| key == 0));
                    assert_eq!(
                        ScalarValues::try_new(array.values()).unwrap().text(0),
                        Some(payload.as_str())
                    );
                }
                Err(error) if !publish => {
                    let fact = error.failure_fact();
                    assert_eq!(fact.class(), FailureClass::Representation);
                    let shape = fact.representation().unwrap();
                    assert_eq!(shape.layout.domain, domain::VALUE_ARRAYS);
                    assert_eq!(shape.layout.code.get(), 1); // Utf8
                    assert_eq!(shape.boundary, RepresentationBoundary::SingleOutput);
                    assert_eq!(shape.required, Some(1 << 31));
                    assert_eq!(shape.extent_limit, Some(i32::MAX as u64));
                    assert_eq!(shape.representable_prefix, None);
                }
                _ => panic!("unexpected output for publish={publish}"),
            }
        }
        cache.clear();
        assert_eq!(tracking.live.load(Ordering::Relaxed), 0);
        assert_eq!(ordinary.reservation_totals(), (0, 0));
    }

    #[test]
    fn ordinary_expansion_preserves_host_refusal_and_charges_until_last_slice() {
        let control = observed();
        let mut work = work(&control);
        let payload = vec![b'q'; 128 * 1024];
        let rows = [Some(payload.as_slice()), None, Some(payload.as_slice())];
        for carrier in [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ] {
            for limit in [4096, usize::MAX] {
                let ordinary = Arc::new(crate::testkit::CountingAllocator::new(limit));
                let host: Arc<dyn novarocks_functions::AggregateStateAllocator> = ordinary.clone();
                let result = materialize_values(&carrier, rows.into_iter(), Some(&host), &mut work);
                if limit == usize::MAX {
                    let values = result.unwrap();
                    let slice = values.slice(2, 1);
                    drop(values);
                    assert!(ordinary.outstanding() >= payload.len());
                    assert_eq!(ScalarValues::try_new(&slice).unwrap().bytes(0), rows[2]);
                    drop(slice);
                } else {
                    assert!(matches!(result, Err(KernelFailure::ResourceExhausted)));
                }
                assert!(ordinary.reservation_totals().0 > 0);
                assert_eq!(ordinary.outstanding(), 0);
            }
        }
    }

    #[test]
    fn high_keys_same_batch_and_reversible_rejection_never_initialize_the_table() {
        let tracking = Arc::new(TrackingAllocator::default());
        let mut cache = DictionaryCache::default();
        cache.install(tracking.clone());
        let source = input(vec![Some("end"); 1_000_000]);
        let identity = Arc::new(());
        let another = Arc::new(());
        let control = observed();
        let mut work = work(&control);
        for batch in [&identity, &identity, &another] {
            assert!(
                cache
                    .probe(
                        use_id(),
                        Arc::downgrade(&source),
                        source.len(),
                        &Arc::downgrade(batch),
                        [0, 1].into_iter(),
                        |_| Ok(Some(source.len() - 1)),
                        false,
                        &mut work,
                    )
                    .unwrap()
                    .is_none()
            );
        }
        assert!(cache.entries.as_slice()[0].1.slots.is_none());
        assert_eq!(cache.entries.as_slice()[0].1.observation.seen, 2);
        let different_source = input(vec![Some("end")]);
        tracking.refuse.store(true, Ordering::Relaxed);
        for batch in [&identity, &another] {
            assert!(
                cache
                    .probe(
                        use_id(),
                        Arc::downgrade(&different_source),
                        1,
                        &Arc::downgrade(batch),
                        [0].into_iter(),
                        |_| Ok(Some(0)),
                        false,
                        &mut work,
                    )
                    .unwrap()
                    .is_none()
            );
        }
        assert!(cache.entries.as_slice()[0].1.slots.is_none());
    }

    #[test]
    fn frozen_offset_geometry_keeps_exact_boundaries_for_each_layout() {
        let max = i32::MAX as u128;
        for carrier in [DataType::Utf8, DataType::Utf8View] {
            assert!(fits_frozen_offsets(&carrier, max - 1));
            assert!(fits_frozen_offsets(&carrier, max));
            assert!(!fits_frozen_offsets(&carrier, max + 1));
        }
        assert!(fits_frozen_offsets(&DataType::LargeUtf8, max + 1));
    }

    #[test]
    fn large_demand_orders_keys_without_reordering_computation() {
        let source_len = 900;
        let source = input(vec![Some("key"); source_len]);
        let origin = Arc::downgrade(&source);
        let first = Arc::new(());
        let second = Arc::new(());
        let mut cache = DictionaryCache::default();
        cache.install(Arc::new(TrackingAllocator::default()));
        let control = observed();
        let mut work = work(&control);
        let rows = (0..source_len * 2).collect::<Vec<_>>();
        let key = |row| Ok(Some(source_len - 1 - row % source_len));
        let first_probe = cache
            .probe(
                use_id(),
                origin.clone(),
                source_len,
                &Arc::downgrade(&first),
                rows.iter().copied(),
                key,
                true,
                &mut work,
            )
            .unwrap();
        assert!(first_probe.is_none());
        let probe = cache
            .probe(
                use_id(),
                origin,
                source_len,
                &Arc::downgrade(&second),
                rows.iter().copied(),
                key,
                true,
                &mut work,
            )
            .unwrap()
            .expect("large complete demand promotes");
        assert!(probe.first_ordinals().eq(0..source_len));
        assert!(
            probe
                .complete_bottom
                .unwrap()
                .as_slice()
                .iter()
                .map(|entry| entry.key)
                .eq(0..source_len)
        );
    }

    #[test]
    fn declined_workspace_and_key_publication_preserve_ordinary_demand() {
        let tracking = Arc::new(TrackingAllocator::default());
        let mut cache = DictionaryCache::default();
        cache.install(tracking.clone());
        let source = input(vec![Some("oslo"), Some("rome")]);
        let origin = Arc::downgrade(&source);
        let control = observed();
        let mut work = work(&control);
        let carrier = FunctionValueType::new(DataType::Utf8View, true);
        let computed: ArrayRef = Arc::new(StringViewArray::from(vec!["ROME", "OSLO"]));
        let first = Arc::new(());
        let second = Arc::new(());
        let third = Arc::new(());
        for batch in [&first, &second] {
            let probe = cache
                .probe(
                    use_id(),
                    origin.clone(),
                    2,
                    &Arc::downgrade(batch),
                    [0, 1].into_iter(),
                    |row| Ok(Some(1 - row)),
                    true,
                    &mut work,
                )
                .unwrap();
            if Arc::ptr_eq(batch, &second) {
                let probe = probe.expect("two independently observed batches promote");
                assert!(probe.complete_bottom.is_some());
                assert!(matches!(
                    cache
                        .finish(probe, &computed, &[], &carrier, false, None, &mut work)
                        .unwrap(),
                    Completed::Ordinary(..)
                ));
            } else {
                assert!(probe.is_none());
            }
        }
        let retained = tracking.live.load(Ordering::Relaxed);
        tracking.refuse.store(true, Ordering::Relaxed);
        assert!(
            cache
                .probe(
                    use_id(),
                    origin.clone(),
                    2,
                    &Arc::downgrade(&third),
                    [0].into_iter(),
                    |_| panic!("declined workspace must not prepare a key mapping"),
                    true,
                    &mut work,
                )
                .unwrap()
                .is_none()
        );
        assert_eq!(tracking.live.load(Ordering::Relaxed), retained);
        tracking.refuse.store(false, Ordering::Relaxed);
        let keys = [Some(1), None, Some(0), Some(1)];
        let probe = cache
            .probe(
                use_id(),
                origin,
                2,
                &Arc::downgrade(&third),
                [0, 1, 2, 3].into_iter(),
                |row| Ok(keys[row]),
                true,
                &mut work,
            )
            .unwrap()
            .expect("only the NULL key needs computation");
        assert_eq!(probe.first_ordinals().collect::<Vec<_>>(), [1]);
        tracking.refuse.store(true, Ordering::Relaxed);
        let computed: ArrayRef = Arc::new(StringViewArray::from(vec![None::<&str>]));
        let ordinary = Arc::new(crate::testkit::CountingAllocator::new(usize::MAX));
        let host: Arc<dyn novarocks_functions::AggregateStateAllocator> = ordinary.clone();
        let Completed::Ordinary(output, errors) = cache
            .finish(
                probe,
                &computed,
                &[],
                &carrier,
                true,
                Some(&host),
                &mut work,
            )
            .unwrap()
        else {
            panic!("key publication declined; deliver the ordinary carrier");
        };
        assert!(errors.is_empty());
        let result = ScalarValues::try_new(&output).unwrap();
        assert_eq!(
            [
                result.text(0),
                result.text(1),
                result.text(2),
                result.text(3)
            ],
            [Some("ROME"), None, Some("OSLO"), Some("ROME")]
        );
        assert_eq!(tracking.live.load(Ordering::Relaxed), retained);
        assert!(ordinary.outstanding() > 0);
        drop(output);
        assert_eq!(ordinary.outstanding(), 0);
    }

    #[test]
    fn ordinary_long_byte_copy_observes_cancellation_and_refunds() {
        struct CancelDuringCopy(AtomicUsize);

        impl novarocks_functions::KernelEvaluationControl for CancelDuringCopy {
            fn checkpoint(&self, work: u32) -> Result<(), KernelFailure> {
                let done = self.0.fetch_add(work as usize, Ordering::Relaxed);
                if done + work as usize >= 64 * 1024 {
                    return Err(KernelFailure::Cancelled);
                }
                Ok(())
            }

            fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
                unreachable!()
            }
        }

        let input = "z".repeat(1024 * 1024);
        for carrier in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let ordinary = Arc::new(crate::testkit::CountingAllocator::new(usize::MAX));
            let host: Arc<dyn novarocks_functions::AggregateStateAllocator> = ordinary.clone();
            let cancellation = CancelDuringCopy(AtomicUsize::new(0));
            let control = super::super::ObservedControl {
                original: &cancellation,
                refused: AtomicBool::new(false),
                operation_aborted: AtomicBool::new(false),
            };
            let mut work = work(&control);
            let result = materialize_values(
                &carrier,
                [None, Some(input.as_bytes())].into_iter(),
                Some(&host),
                &mut work,
            );
            assert!(matches!(result, Err(KernelFailure::Cancelled)));
            assert!(ordinary.reservation_totals().0 >= input.len());
            assert_eq!(ordinary.outstanding(), 0);
        }
    }

    #[test]
    fn duplicate_errors_scatter_in_current_order_and_only_successful_nulls_are_reused() {
        let source = input(vec![Some("blank"), Some("error"), Some("value")]);
        let weak = Arc::downgrade(&source);
        let mut cache = DictionaryCache::default();
        cache.install(Arc::new(TrackingAllocator::default()));
        let observed = observed();
        let mut work = work(&observed);
        let ty = FunctionValueType::new(DataType::Utf8View, true);
        let first = Arc::new(());
        assert!(
            cache
                .probe(
                    use_id(),
                    weak.clone(),
                    3,
                    &Arc::downgrade(&first),
                    [0, 1].into_iter(),
                    |row| Ok(Some(row)),
                    false,
                    &mut work,
                )
                .unwrap()
                .is_none()
        );

        let second = Arc::new(());
        let keys = [1, 0, 1, 2];
        let probe = cache
            .probe(
                use_id(),
                weak.clone(),
                3,
                &Arc::downgrade(&second),
                [0, 1, 2, 3].into_iter(),
                |row| Ok(Some(keys[row])),
                false,
                &mut work,
            )
            .unwrap()
            .unwrap();
        assert_eq!(probe.first_ordinals().collect::<Vec<_>>(), [0, 1, 3]);
        let cause = RowDataError::new(0, "the demanded key failed");
        let computed: ArrayRef = Arc::new(StringViewArray::from(vec![None, None, Some("VALUE")]));
        let Completed::Ordinary(output, errors) = cache
            .finish(
                probe,
                &computed,
                std::slice::from_ref(&cause),
                &ty,
                true,
                None,
                &mut work,
            )
            .unwrap()
        else {
            panic!("the failing key cannot complete the dictionary");
        };
        assert_eq!(&*errors, &[cause.clone(), cause.with_selected_ordinal(2)]);
        let output = output.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(
            output.iter().collect::<Vec<_>>(),
            vec![None, None, None, Some("VALUE")]
        );

        let third = Arc::new(());
        let probe = cache
            .probe(
                use_id(),
                weak,
                3,
                &Arc::downgrade(&third),
                [0, 1, 2].into_iter(),
                |row| Ok(Some(row)),
                false,
                &mut work,
            )
            .unwrap()
            .unwrap();
        assert_eq!(probe.first_ordinals().collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn array_separator_publishes_a_dictionary_after_repeated_key_hits() {
        check_array_separator(false, false);
    }

    #[test]
    fn array_separator_scatters_each_failed_key_to_sparse_ordinals() {
        check_array_separator(true, false);
    }

    #[test]
    fn try_array_separator_catches_only_failed_key_positions() {
        check_array_separator(true, true);
    }

    // Only the evaluator can observe the outer call's actual demand and cache publication.
    fn check_array_separator(oversized: bool, caught: bool) {
        use crate::evaluator::scalar_invocation::{LeafCallObservation, observe_calls};
        use crate::testkit::{
            constant_policy,
            expression_text::{TextColumn, TextContext, type_expression_text},
        };
        use crate::{
            CompiledExpressionInstance, EvaluatedProjection, EvaluationBatch, EvaluationInput,
            ScopeLayouts,
        };
        use arrow::{datatypes::Schema, record_batch::RecordBatch};
        use novarocks_expression_types::{RootOrdinal, ValueId};
        use novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT;
        use novarocks_functions::{
            DataFailureReason, ScalarInvocationActivation, ScalarInvocationScope, Selection,
        };
        use novarocks_scalar_types::{
            CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, SemanticParameters,
        };

        let functions = installed(&[&Text, &Collection, &Value]);
        let parameters = SemanticParameters::default();
        let context = TextContext {
            functions: &functions,
            constant_policy: constant_policy(),
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            parameters: &parameters,
        };
        let sql = if caught {
            "TRY(concat_ws(d,split(d,d)))"
        } else {
            "concat_ws(d,split(d,d))"
        };
        let text = type_expression_text(
            sql,
            &[TextColumn {
                name: "d".to_owned(),
                value: ValueId::new(1),
                value_type: FunctionValueType::new(DataType::Utf8View, false),
            }],
            &context,
            &HarnessControl,
        )
        .unwrap();
        let layout = text.layout().unwrap();
        let mut compilation =
            CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram).unwrap();
        let program = crate::compile_expr_set_pure(
            text.unit(),
            text.environment(),
            ScopeLayouts {
                ports: std::slice::from_ref(layout),
                all_ports: None,
            },
            constant_policy(),
            &functions,
            &mut compilation,
        )
        .unwrap();
        if !caught {
            let call = &program.calls()[&program.roots()[0].use_id];
            let novarocks_functions::PreparedPureKernel::Scalar(kernel) = call.prepared() else {
                panic!("scalar separator")
            };
            assert!(kernel.permits_selected_row_reuse());
            assert!(matches!(
                kernel
                    .contract()
                    .value_argument_types()
                    .nth(1)
                    .unwrap()
                    .data_type(),
                DataType::List(_)
            ));
        }
        let mut evaluator =
            CompiledExpressionInstance::try_new(program, RootOrdinal::new(0), &HarnessControl)
                .unwrap();
        let mut host = RetainingHost {
            allocator: Arc::new(TrackingAllocator::default()),
            calls: 0,
        };
        let other = "|".repeat(if oversized { 1024 * 1024 + 1 } else { 1 });
        let values = [",", other.as_str()];
        let bottom = input(values.map(Some).to_vec());
        let keys = [0, 1, 0, 0, 1, 0];
        for dictionary in [false, true] {
            let array: ArrayRef = if dictionary {
                Arc::new(
                    DictionaryArray::try_new(Int32Array::from(keys.to_vec()), bottom.clone())
                        .unwrap(),
                )
            } else {
                Arc::new(StringViewArray::from(
                    keys.map(|key| values[key as usize]).to_vec(),
                ))
            };
            let schema = Arc::new(Schema::new(vec![
                layout
                    .schema()
                    .field(0)
                    .clone()
                    .with_data_type(array.data_type().clone()),
            ]));
            let data = RecordBatch::try_new(schema, vec![array]).unwrap();
            let selected = if oversized {
                Selection::try_sparse(6, &[0, 1, 3, 4, 5]).unwrap()
            } else {
                Selection::all(6)
            };
            let rounds = if dictionary { 4 } else { 1 };
            for round in 0..rounds {
                let batch = EvaluationBatch::new(EvaluationInput::Batch {
                    batch: &data,
                    source: None,
                });
                let (projection, calls) = observe_calls(|| {
                    evaluator
                        .evaluate_projection_on_batch(
                            &batch,
                            ScalarInvocationScope::new(selected, selected),
                            ScalarInvocationActivation::Activated,
                            &HarnessControl,
                            &mut host,
                        )
                        .unwrap()
                });
                // The first independent batch trains the cache. The inner split
                // can narrow its own demand before the outer call is cached.
                let mut invocations = calls.into_iter().filter_map(|c| match c {
                    LeafCallObservation::Rows { actual, .. } => Some(actual),
                    _ => None,
                });
                if dictionary && round >= 2 && !oversized {
                    assert!(invocations.next().is_none());
                } else {
                    let _split = invocations.next().expect("split");
                    let outer = invocations.next().expect("concat_ws");
                    assert!(invocations.next().is_none());
                    if !dictionary || round == 0 {
                        assert_eq!(outer, selected.iter().collect::<Vec<_>>());
                    } else if round == 1 {
                        assert_eq!(outer, [0, 1]);
                    } else {
                        assert_eq!(outer, [1]);
                    }
                }
                match projection {
                    EvaluatedProjection::Ordinary(result) => {
                        assert!(oversized || !dictionary || round < 3);
                        let actual = ScalarValues::try_new(result.values()).unwrap();
                        for (i, row) in selected.iter().enumerate() {
                            let key = keys[row] as usize;
                            assert_eq!(
                                actual.text(i),
                                (!oversized || key == 0).then_some(values[key])
                            );
                        }
                        if oversized && !caught {
                            assert_eq!(
                                result
                                    .errors()
                                    .iter()
                                    .map(|error| error.selected_ordinal())
                                    .collect::<Vec<_>>(),
                                [1, 3]
                            );
                            assert!(result.errors().iter().all(|e| e.reason()
                                == DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)));
                        } else {
                            assert!(result.errors().is_empty());
                        }
                    }
                    EvaluatedProjection::Dictionary(array) => {
                        assert!(dictionary && !oversized);
                        let array = array
                            .as_any()
                            .downcast_ref::<DictionaryArray<Int32Type>>()
                            .unwrap();
                        assert_eq!(array.keys().values().as_ref(), &keys);
                        let actual = ScalarValues::try_new(array.values()).unwrap();
                        assert_eq!([actual.text(0), actual.text(1)], values.map(Some));
                    }
                    _ => panic!("a computed separator cannot forward the source"),
                }
            }
        }
    }
}
