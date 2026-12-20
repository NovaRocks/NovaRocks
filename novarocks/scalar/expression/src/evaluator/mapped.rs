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

//! Compact logical rows borrowing previously evaluated source backing.

use super::{Work, gather, internal};
use arrow::{
    array::{
        Array, ArrayRef, BooleanArray, DictionaryArray, UInt64Array, new_empty_array,
        new_null_array, types::Int32Type,
    },
    buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer},
    compute::concat,
    datatypes::DataType,
};
use novarocks_functions::{
    AggregateStateAllocator, KernelFailure, RowDataError,
    opaque_memory::{OpaqueReservation, OpaqueRetainedCharge},
    selected_copy::{CopyIndices, CopyOperationError, concat_copy_in, slice_copy_in, take_copy_in},
};
use std::{
    alloc::Layout,
    collections::HashMap,
    hash::Hash,
    sync::{Arc, Weak},
};

pub(super) struct StringDictionary<'a>(&'a DictionaryArray<Int32Type>);

impl<'a> StringDictionary<'a> {
    pub(super) fn from_array(
        layout: &DataType,
        array: &'a ArrayRef,
    ) -> Result<Option<Self>, KernelFailure> {
        if !super::input::is_direct_string_dictionary(layout, array.data_type()) {
            return Ok(None);
        }
        array
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .map(Self)
            .map(Some)
            .ok_or_else(|| internal("checked string dictionary is not an Int32 array"))
    }

    pub(super) fn source(&self) -> Weak<dyn Array> {
        Arc::downgrade(self.0.values())
    }

    pub(super) fn len(&self) -> usize {
        self.0.values().len()
    }

    pub(super) fn keys(&self) -> &arrow::array::Int32Array {
        self.0.keys()
    }

    pub(super) fn key(&self, row: usize) -> Result<Option<usize>, KernelFailure> {
        let keys = self.0.keys();
        if row >= keys.len() {
            return Err(internal("demanded dictionary key is outside its carrier"));
        }
        if keys.is_null(row) {
            return Ok(None);
        }
        let key = usize::try_from(keys.value(row))
            .map_err(|_| internal("negative dictionary bottom address"))?;
        if key >= self.len() {
            return Err(internal("dictionary key is outside its checked bottom"));
        }
        Ok(Some(key))
    }
}

pub(super) struct MappedValues {
    ty: DataType,
    sources: Vec<ArrayRef>,
    rows: Vec<Option<(usize, usize)>>,
    errors: Box<[RowDataError]>,
    allocator: Option<Arc<dyn AggregateStateAllocator>>,
    _mapping_reservation: Option<OpaqueReservation>,
}

pub(super) fn reserve(
    allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    bytes: usize,
) -> Result<Option<OpaqueReservation>, KernelFailure> {
    let Some(host) = allocator else {
        return Ok(None);
    };
    if bytes == 0 {
        return Ok(None);
    }
    let authority = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    authority.reserve_operation(bytes).map(Some)
}

pub(super) fn bytes<T>(len: usize) -> Result<usize, KernelFailure> {
    Layout::array::<T>(len)
        .map(|layout| layout.size())
        .map_err(|_| KernelFailure::ResourceExhausted)
}

pub(super) fn buffer<T>(len: usize) -> Result<Vec<T>, KernelFailure> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(len)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(values)
}

pub(super) struct ScopedMap<K, V> {
    entries: HashMap<K, V>,
    _reservation: Option<OpaqueReservation>,
}
impl<K: Eq + Hash, V> ScopedMap<K, V> {
    pub(super) fn new() -> Self {
        Self {
            entries: HashMap::new(),
            _reservation: None,
        }
    }

    pub(super) fn get(&self, key: &K) -> Option<&V> {
        self.entries.get(key)
    }

    pub(super) fn insert(
        &mut self,
        key: K,
        value: V,
        allocator: Option<&Arc<dyn AggregateStateAllocator>>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        if self.entries.len() == self.entries.capacity() {
            let capacity = self
                .entries
                .len()
                .checked_mul(2)
                .and_then(|n| n.checked_add(1))
                .ok_or(KernelFailure::ResourceExhausted)?;
            // Charge the requested inline entries. Extra slots in the returned
            // table only inform when to request the next growth.
            let layout =
                novarocks_scalar_types::owned_resources::hashmap::entry_layout::<K, V>(capacity)
                    .map_err(|cause| internal(&cause.to_string()))?;
            work.flush()?;
            let reservation = reserve(allocator, layout.size())?;
            let mut grown = HashMap::new();
            grown
                .try_reserve(capacity)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            work.flush()?;
            for (key, value) in self.entries.drain() {
                grown.insert(key, value);
                work.step()?;
            }
            self.entries = grown;
            self._reservation = reservation;
        }
        self.entries.insert(key, value);
        work.step()
    }
}

impl MappedValues {
    pub(super) fn new(
        ty: &DataType,
        source_capacity: usize,
        rows: usize,
        allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let bytes = bytes::<Option<(usize, usize)>>(rows)?
            .checked_add(bytes::<ArrayRef>(source_capacity)?)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let reservation = reserve(allocator, bytes)?;
        Ok(Self {
            ty: ty.clone(),
            sources: buffer(source_capacity)?,
            rows: buffer(rows)?,
            errors: Box::default(),
            allocator: allocator.cloned(),
            _mapping_reservation: reservation,
        })
    }

    /// Keep key NULL distinct from a populated key whose checked bottom
    /// occurrence is NULL. Only demanded bottom positions are ever projected.
    pub(super) fn from_string_dictionary(
        layout: &DataType,
        array: &ArrayRef,
        rows: impl ExactSizeIterator<Item = Result<usize, KernelFailure>>,
        allocator: Option<&Arc<dyn AggregateStateAllocator>>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Self, KernelFailure> {
        let dictionary = StringDictionary::from_array(layout, array)?
            .ok_or_else(|| internal("string dictionary differs from its frozen layout"))?;
        let capacity = rows.len().min(dictionary.len());
        let _bottom_reservation = reserve(allocator, bytes::<usize>(capacity)?)?;
        let mut bottom = buffer::<usize>(capacity)?;
        let mut by_key = ScopedMap::<usize, usize>::new();
        let mut result = Self::new(layout, 1, rows.len(), allocator)?;
        for row in rows {
            work.step()?;
            let mapped = if let Some(key) = dictionary.key(row?)? {
                let ordinal = if let Some(&ordinal) = by_key.get(&key) {
                    ordinal
                } else {
                    let ordinal = bottom.len();
                    by_key.insert(key, ordinal, allocator, work)?;
                    bottom.push(key);
                    ordinal
                };
                Some((0, ordinal))
            } else {
                None
            };
            // The private result already reserved exactly the demand length.
            // The compact source is installed below after discovering its rows.
            result.rows.push(mapped);
        }
        work.flush()?;
        let source = if layout == &DataType::Utf8View {
            novarocks_functions::selected_copy::selected_utf8_offsets_as_view(
                dictionary.0.values(),
                bottom.iter().copied(),
                allocator,
                work.control,
            )?
        } else {
            take_rows(
                dictionary.0.values(),
                bottom.iter().copied().map(Some),
                allocator,
                work,
            )?
        };
        result.push_source(source)?;
        Ok(result)
    }

    pub(super) fn with_errors(mut self, errors: Box<[RowDataError]>) -> Self {
        self.errors = errors;
        self
    }

    pub(super) fn errors(&self) -> &[RowDataError] {
        &self.errors
    }

    pub(super) fn into_errors(self) -> Box<[RowDataError]> {
        self.errors
    }

    pub(super) fn catch_try_errors(
        &mut self,
        catches: impl Fn(&RowDataError) -> bool,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        let mut errors = std::mem::take(&mut self.errors).into_vec();
        let mut keep = 0;
        for ordinal in 0..errors.len() {
            if catches(&errors[ordinal]) {
                self.rows[errors[ordinal].selected_ordinal()] = None;
            } else {
                errors.swap(ordinal, keep);
                keep += 1;
            }
            work.step()?;
        }
        errors.truncate(keep);
        self.errors = errors.into_boxed_slice();
        Ok(())
    }

    pub(super) fn data_type(&self) -> &DataType {
        &self.ty
    }

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn sources(&self) -> &[ArrayRef] {
        &self.sources
    }

    pub(super) fn allocator(&self) -> Option<&Arc<dyn AggregateStateAllocator>> {
        self.allocator.as_ref()
    }

    pub(super) fn copy_mapping(
        &self,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Self, KernelFailure> {
        let mut result = Self::new(
            &self.ty,
            self.sources.len(),
            self.rows.len(),
            self.allocator(),
        )?;
        for source in &self.sources {
            result.sources.push(Arc::clone(source));
            work.step()?;
        }
        for &row in &self.rows {
            result.rows.push(row);
            work.step()?;
        }
        let mut errors = buffer(self.errors.len())?;
        for error in &self.errors {
            errors.push(error.clone());
            work.step()?;
        }
        Ok(result.with_errors(errors.into_boxed_slice()))
    }

    pub(super) fn address(&self, ordinal: usize) -> Option<(usize, usize)> {
        self.rows[ordinal]
    }

    /// A COALESCE result only needs the addressed sources. In particular,
    /// an IF can carry its condition column in the source table as well.
    pub(super) fn select_hits(
        &self,
        hits: &[usize],
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Self, KernelFailure> {
        let _scratch = reserve(
            self.allocator(),
            bytes::<Option<usize>>(self.sources.len())?,
        )?;
        let mut remap = buffer(self.sources.len())?;
        for _ in &self.sources {
            remap.push(None);
            work.step()?;
        }
        let mut result = Self::new(
            &self.ty,
            self.sources.len().min(hits.len()),
            hits.len(),
            self.allocator(),
        )?;
        let mut slots = 0usize;
        for &local in hits {
            let (source, row) = self
                .address(local)
                .ok_or_else(|| internal("COALESCE hit has no mapped address"))?;
            let slot = match remap[source] {
                Some(slot) => slot,
                None => {
                    let array = &self.sources[source];
                    slots = slots.saturating_add(array.len());
                    let slot = result.push_source(Arc::clone(array))?;
                    remap[source] = Some(slot);
                    slot
                }
            };
            result.push(Some((slot, row)))?;
            work.step()?;
        }
        // A mapped IF arm can itself be a private scalar result. Compact
        // oversized backing by the selected addresses, even if the same
        // array occurs in several slots. Arc counts cannot identify owners.
        // A collection capture can contain many elements per row. Keep the
        // addressed backing shared across lambda invocations instead of
        // copying the entire collection for each element.
        if !self.ty.is_nested() && slots > hits.len() {
            let compact = if let [only] = result.sources.as_slice() {
                let rows = result
                    .rows
                    .iter()
                    .map(|row| row.expect("hit has an address").1);
                select_hits(only, rows, self.allocator(), work)?
            } else {
                use novarocks_functions::control_values::{
                    AssemblyFailure, AssemblyPlan, assemble_values,
                };
                let _sources = reserve(
                    self.allocator(),
                    bytes::<Option<&ArrayRef>>(result.sources.len())?,
                )?;
                let mut sources = buffer(result.sources.len())?;
                for source in &result.sources {
                    sources.push(Some(source));
                    work.step()?;
                }
                work.flush()?;
                assemble_values(
                    AssemblyPlan::Indexed {
                        result_type: &self.ty,
                        sources: &sources,
                        choices: &result.rows,
                    },
                    work.control,
                )
                .map_err(AssemblyFailure::into_kernel)?
            };
            result.sources.clear();
            result.push_source(compact)?;
            for (row, address) in result.rows.iter_mut().enumerate() {
                *address = Some((0, row));
                work.step()?;
            }
        }
        Ok(result)
    }

    /// Compact a proven ordered subset of successful rows without copying
    /// the value sources or allocating a second mapping.
    pub(super) fn retain_successful_positions(
        &mut self,
        positions: impl IntoIterator<Item = Result<usize, KernelFailure>>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        let mut count = 0;
        let mut previous = None;
        let mut errors = self.errors.iter().peekable();
        for position in positions {
            let position = position?;
            if previous.is_some_and(|previous| previous >= position) {
                return Err(internal("mapped positions are not in their original order"));
            }
            while errors
                .peek()
                .is_some_and(|error| error.selected_ordinal() < position)
            {
                errors.next();
                work.step()?;
            }
            if errors
                .peek()
                .is_some_and(|error| error.selected_ordinal() == position)
            {
                return Err(internal("failed mapped argument remained active"));
            }
            self.rows[count] = *self
                .rows
                .get(position)
                .ok_or_else(|| internal("mapped position is outside its original extent"))?;
            previous = Some(position);
            count += 1;
            work.step()?;
        }
        self.rows.truncate(count);
        self.errors = Box::default();
        Ok(())
    }

    pub(super) fn value(&self, ordinal: usize) -> Option<(&ArrayRef, usize)> {
        self.address(ordinal)
            .map(|(source, row)| (&self.sources[source], row))
    }

    pub(super) fn is_null(
        &self,
        ordinal: usize,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<bool, KernelFailure> {
        match self.value(ordinal) {
            Some((array, row)) => {
                novarocks_functions::inspect_logical_null(array.as_ref(), row, || work.step())
            }
            None => Ok(true),
        }
    }

    pub(super) fn boolean(&self, ordinal: usize) -> Result<Option<bool>, KernelFailure> {
        let Some((array, row)) = self.value(ordinal) else {
            return Ok(None);
        };
        let values = array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                super::invalid("mapped Boolean operand differs from its frozen carrier")
            })?;
        Ok((!values.is_null(row)).then(|| values.value(row)))
    }

    pub(super) fn push_source(&mut self, source: ArrayRef) -> Result<usize, KernelFailure> {
        if self.sources.len() >= self.sources.capacity() {
            return Err(internal("mapped result exceeded its admitted source table"));
        }
        let index = self.sources.len();
        self.sources.push(source);
        Ok(index)
    }

    pub(super) fn push(&mut self, row: Option<(usize, usize)>) -> Result<(), KernelFailure> {
        if self.rows.len() >= self.rows.capacity() {
            return Err(internal("mapped result exceeded its admitted row extent"));
        }
        if row.is_some_and(|(source, row)| {
            self.sources
                .get(source)
                .is_none_or(|array| row >= array.len())
        }) {
            return Err(internal("mapped row is outside its original backing"));
        }
        self.rows.push(row);
        Ok(())
    }

    pub(super) fn materialize(
        &self,
        ordinals: impl ExactSizeIterator<Item = usize> + Clone,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<ArrayRef, KernelFailure> {
        let rows = ordinals.len();
        if rows == 0 {
            return Ok(new_empty_array(&self.ty));
        }
        let mut selected = None;
        let mut multiple = false;
        let mut first = None;
        let mut contiguous = true;
        for (position, ordinal) in ordinals.clone().enumerate() {
            let address = self
                .rows
                .get(ordinal)
                .ok_or_else(|| internal("mapped selection exceeds its actual row extent"))?;
            if let Some((source, row)) = address {
                multiple |= selected.is_some_and(|selected| selected != *source);
                selected = Some(*source);
                if position == 0 {
                    first = Some(*row);
                }
                contiguous &= first.and_then(|first| first.checked_add(position)) == Some(*row);
            } else {
                contiguous = false;
            }
            work.step()?;
        }
        if multiple {
            return self.materialize_mixed(ordinals, work);
        }
        let Some(source) = selected else {
            let null = new_null_array(&self.ty, 1);
            return take_rows(
                &null,
                (0..rows).map(|_| None),
                self.allocator.as_ref(),
                work,
            );
        };
        if contiguous {
            return slice_rows(
                &self.sources[source],
                first.expect("nonempty contiguous mapping"),
                rows,
                self.allocator.as_ref(),
                work,
            );
        }
        take_rows(
            &self.sources[source],
            ordinals.map(|ordinal| self.rows[ordinal].map(|(_, row)| row)),
            self.allocator.as_ref(),
            work,
        )
    }

    fn materialize_mixed(
        &self,
        ordinals: impl ExactSizeIterator<Item = usize> + Clone,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<ArrayRef, KernelFailure> {
        // Each original copy receives only the selected physical rows of that
        // source. The final permutation reads exclusively these compact pieces.
        let capacity = self.sources.len();
        let rows = ordinals.len();
        let bytes = [
            bytes::<(usize, usize)>(rows)?,
            bytes::<Option<usize>>(rows)?,
            bytes::<ArrayRef>(capacity)?,
            bytes::<usize>(capacity)?,
            bytes::<usize>(
                capacity
                    .checked_add(1)
                    .ok_or(KernelFailure::ResourceExhausted)?,
            )?,
        ]
        .into_iter()
        .try_fold(0usize, |sum, size| {
            sum.checked_add(size)
                .ok_or(KernelFailure::ResourceExhausted)
        })?;
        let _scratch = reserve(self.allocator.as_ref(), bytes)?;
        let mut permutation = buffer::<Option<usize>>(rows)?;
        permutation.resize(rows, None);
        let mut counts = buffer::<usize>(capacity)?;
        counts.resize(capacity, 0);
        for ordinal in ordinals.clone() {
            if let Some((source, _)) = self.rows[ordinal] {
                counts[source] += 1;
            }
            work.step()?;
        }
        let mut offsets = buffer(capacity + 1)?;
        offsets.push(0usize);
        for &count in &counts {
            offsets.push(offsets.last().copied().unwrap() + count);
            work.step()?;
        }
        let mut grouped = buffer(rows)?;
        grouped.resize(rows, (0, 0));
        counts.fill(0);
        for (output, ordinal) in ordinals.enumerate() {
            if let Some((source, row)) = self.rows[ordinal] {
                grouped[offsets[source] + counts[source]] = (output, row);
                counts[source] += 1;
            }
            work.step()?;
        }
        let mut pieces = buffer(capacity)?;
        let mut offset = 0usize;
        for (source, bounds) in offsets.windows(2).enumerate() {
            let group = &grouped[bounds[0]..bounds[1]];
            if group.is_empty() {
                continue;
            }
            for (local, &(row, _)) in group.iter().enumerate() {
                permutation[row] = Some(
                    offset
                        .checked_add(local)
                        .ok_or(KernelFailure::ResourceExhausted)?,
                );
                work.step()?;
            }
            pieces.push(take_rows(
                &self.sources[source],
                group.iter().map(|&(_, row)| Some(row)),
                self.allocator.as_ref(),
                work,
            )?);
            offset = offset
                .checked_add(group.len())
                .ok_or(KernelFailure::ResourceExhausted)?;
        }
        work.flush()?;
        let joined = match &self.allocator {
            Some(host) => concat_copy_in(pieces, (), Arc::clone(host), work.control)
                .map_err(copy_failure)?
                .into_values(),
            None => concat(
                &pieces
                    .iter()
                    .map(|array| array.as_ref())
                    .collect::<Vec<_>>(),
            )
            .map_err(|cause| {
                novarocks_functions::control_values::AssemblyFailure::arrow("", cause).into_kernel()
            })?,
        };
        work.flush()?;
        take_rows(
            &joined,
            permutation.into_iter(),
            self.allocator.as_ref(),
            work,
        )
    }
}

pub(super) fn slice_rows(
    array: &ArrayRef,
    offset: usize,
    rows: usize,
    allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<ArrayRef, KernelFailure> {
    if offset == 0 && rows == array.len() {
        return Ok(Arc::clone(array));
    }
    work.flush()?;
    match allocator {
        Some(host) => Ok(slice_copy_in(
            Arc::clone(array),
            offset,
            rows,
            (),
            Arc::clone(host),
            work.control,
        )
        .map_err(copy_failure)?
        .into_values()),
        None => {
            let values = array.slice(offset, rows);
            work.flush()?;
            Ok(values)
        }
    }
}

pub(super) fn select_hits(
    array: &ArrayRef,
    hits: impl ExactSizeIterator<Item = usize>,
    allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<ArrayRef, KernelFailure> {
    // Hosted flat take can relinquish the input immediately. For other
    // carriers use the same checked interleave as final guarded assembly.
    if allocator.is_some()
        && !matches!(
            array.data_type(),
            DataType::Boolean
                | DataType::Int32
                | DataType::Int64
                | DataType::Float64
                | DataType::Utf8
                | DataType::Timestamp(_, _)
        )
    {
        use novarocks_functions::control_values::{AssemblyFailure, AssemblyPlan, assemble_values};
        let _scratch = reserve(allocator, bytes::<Option<(usize, usize)>>(hits.len())?)?;
        let mut choices = buffer(hits.len())?;
        for row in hits {
            choices.push(Some((0, row)));
            work.step()?;
        }
        work.flush()?;
        return assemble_values(
            AssemblyPlan::Indexed {
                result_type: array.data_type(),
                sources: &[Some(array)],
                choices: &choices,
            },
            work.control,
        )
        .map_err(AssemblyFailure::into_kernel);
    }
    take_rows_with(array, hits.map(Some), allocator, work, true)
}

pub(super) fn take_rows(
    array: &ArrayRef,
    rows: impl ExactSizeIterator<Item = Option<usize>>,
    allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<ArrayRef, KernelFailure> {
    take_rows_with(array, rows, allocator, work, false)
}

fn take_rows_with(
    array: &ArrayRef,
    rows: impl ExactSizeIterator<Item = Option<usize>>,
    allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
    independent_flat: bool,
) -> Result<ArrayRef, KernelFailure> {
    let len = rows.len();
    let projection_charge = reserve(allocator, bytes::<Option<u64>>(len)?)?;
    let mut indices = buffer(len)?;
    let mut has_nulls = false;
    for row in rows {
        has_nulls |= row.is_none();
        indices.push(
            row.map(u64::try_from)
                .transpose()
                .map_err(|_| KernelFailure::ResourceExhausted)?,
        );
        work.step()?;
    }
    let Some(host) = allocator else {
        return gather(array, &indices, work);
    };

    // Adopt two explicitly sized buffers. The original one-node author
    // supplies the Buffer owners and Array Arc geometry for this index.
    let bitmap_bytes = if has_nulls { len.div_ceil(8) } else { 0 };
    let structural = std::cell::Cell::new(0usize);
    let record = |size| {
        structural.set(
            structural
                .get()
                .checked_add(size)
                .ok_or(KernelFailure::ResourceExhausted)?,
        );
        Ok(())
    };
    let mut layout = |layout: Layout| record(layout.size());
    let mut opaque = record;
    let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut layout,
        &mut opaque,
    );
    use novarocks_functions::selected_copy::{
        CopyConstructionError, preflight_arrow_node_structure_construction,
    };
    preflight_arrow_node_structure_construction(
        &DataType::UInt64,
        has_nulls,
        &mut creation,
        &mut |boundary| if boundary { work.flush() } else { work.step() },
    )
    .map_err(|error| match error {
        CopyConstructionError::Copy(error) => error.into_kernel(),
        CopyConstructionError::Creator(error) => error,
        CopyConstructionError::Resource(error) => KernelFailure::from_domain(error),
    })?;
    let index_width = bytes::<u64>(len)?
        .checked_add(bitmap_bytes)
        .and_then(|size| size.checked_add(structural.get()))
        .ok_or(KernelFailure::ResourceExhausted)?;
    let index_charge = reserve(allocator, index_width)?;
    let mut values = buffer(len)?;
    let mut validity = buffer(bitmap_bytes)?;
    validity.resize(bitmap_bytes, 0u8);
    for (ordinal, value) in indices.into_iter().enumerate() {
        if has_nulls && value.is_some() {
            validity[ordinal / 8] |= 1 << (ordinal % 8);
        }
        values.push(value.unwrap_or(0));
        work.step()?;
    }
    drop(projection_charge);
    work.flush()?;
    let nulls =
        has_nulls.then(|| NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(validity), 0, len)));
    let indices = CopyIndices::UInt64(Arc::new(UInt64Array::new(
        ScalarBuffer::from(values),
        nulls,
    )));
    let copy = if independent_flat {
        novarocks_functions::selected_copy::take_flat_owned_copy_in
    } else {
        take_copy_in
    };
    let copied = copy(
        Arc::clone(array),
        indices,
        index_charge,
        Arc::clone(host),
        work.control,
    )
    .map_err(copy_failure)?;
    #[cfg(test)]
    super::lambda_observation::record(|| super::lambda_observation::Event::Gather {
        is_collection: matches!(
            array.data_type(),
            DataType::List(_) | DataType::LargeList(_) | DataType::Map(..)
        ),
        new_stock: copied.new_buffer_stock(),
    });
    Ok(copied.into_values())
}

fn copy_failure(error: CopyOperationError) -> KernelFailure {
    match error {
        CopyOperationError::Control(error) => error,
        CopyOperationError::Preflight(error) => error.into_kernel(),
        CopyOperationError::OriginalData(error) => internal(error.text()),
    }
}

#[cfg(test)]
mod tests;
