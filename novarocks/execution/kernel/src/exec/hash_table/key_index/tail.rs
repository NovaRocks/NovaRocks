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

//! An index's private, append-only representative tail. Full blocks move
//! directly to the immutable page directory. The first borrowed read of a
//! partial block can request a snapshot without consuming it on failure.

use super::{
    KeyEquality, KeySpec, NullPolicy, PreparedKeyBatch,
    canonical_store::OwnedCanonicalColumn,
    checkpoint_at,
    fixed_store::{self, OwnedFixedColumn},
    invariant, original,
    owned_batch::{Column, CompareScratch, OwnedKeyBatch, PageRow},
    shared,
    store::OwnedByteColumn,
    vector,
};
use crate::{
    exec::{
        hash_table::key_builder::{
            canonical_component_forms, canonical_component_payload, identity_bytes_equal,
        },
        pipeline::operator::{ConstructionFailure, InputConstructionOwner},
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use arrow::array::ArrayRef;
use novarocks_functions::{AggregateStateAllocator, KernelEvaluationControl};
use novarocks_scalar_types::{FunctionValueType, ValueLayout, ValueTypeStorageLifetime};
use novarocks_value_arrays::{
    ByteLayout, ValueViolation,
    build::{BuiltArray, ValueBuilder, WriteFailure},
};
use std::{
    ops::Range,
    sync::{Arc, Mutex, OnceLock},
};

// A soft page target. A single larger value still fits in its own block.
pub(super) const PAGE_TARGET: usize = 64 * 1024;

pub(super) struct Construction<'a> {
    pub(super) spec: &'a KeySpec,
    pub(super) column: usize,
    pub(super) owner: &'a dyn InputConstructionOwner,
    pub(super) host: Arc<dyn AggregateStateAllocator>,
    pub(super) control: &'a dyn KernelEvaluationControl,
    pub(super) storage: &'a ValueTypeStorageLifetime,
}

struct ColumnWriter {
    // Fixed arrays are typed between appends, so probes use the ordinary
    // fixed comparison without constructing temporary keys.
    fixed: Option<ArrayRef>,
    width: usize,
    view: Option<ValueBuilder>,
    canonical: bool,
    nullable: bool,
    bytes: usize,
}
struct Writer {
    columns: Vec<ColumnWriter>,
    len: usize,
    storage: ValueTypeStorageLifetime,
}

pub(super) struct KeyTail {
    // Appends and normal sealing have exclusive access. Only an incremental
    // reader can race another reader while freezing this final block.
    writer: Mutex<Option<Writer>>,
    snapshot: OnceLock<Arc<OwnedKeyBatch>>,
}

fn invalid() -> ExecutionFailure {
    invariant(ValueViolation::RowTransaction)
}
fn write_error(error: WriteFailure<ExecutionFailure>) -> ExecutionFailure {
    match error {
        WriteFailure::Full => invalid(),
        WriteFailure::Failure(cause) => original(cause),
    }
}
impl KeyTail {
    pub(super) fn new(
        input: &PreparedKeyBatch<'_>,
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Self> {
        let mut columns = vector(owner, input.spec.types().len())?;
        for (column, ty) in input.spec.types().iter().enumerate() {
            control.checkpoint(0)?;
            let (view, canonical, width) = if let Some(bytes) = input.bytes(column)? {
                let layout = if bytes.is_utf8() {
                    ByteLayout::Utf8View
                } else {
                    ByteLayout::BinaryView
                };
                (Some(ValueBuilder::new(layout)), false, 0)
            } else if super::prepared::is_fixed(ty.data_type()) {
                (None, false, fixed_store::fixed_width(ty.data_type())?)
            } else {
                (Some(ValueBuilder::new(ByteLayout::BinaryView)), true, 0)
            };
            columns.push(ColumnWriter {
                fixed: None,
                width,
                view,
                canonical,
                nullable: false,
                bytes: 0,
            });
        }
        Ok(Self {
            writer: Mutex::new(Some(Writer {
                columns,
                len: 0,
                storage: owner.storage_lifetime(),
            })),
            snapshot: OnceLock::new(),
        })
    }
    #[cfg(test)]
    pub(super) fn first_payload_address(&self) -> usize {
        let writer = self.writer.lock().unwrap();
        writer.as_ref().unwrap().columns[0]
            .view
            .as_ref()
            .unwrap()
            .view_value(0)
            .unwrap()
            .unwrap()
            .as_ptr()
            .addr()
    }
    pub(super) fn is_sealed(&self) -> bool {
        self.snapshot.get().is_some()
    }
    pub(super) fn append(
        &mut self,
        input: &PreparedKeyBatch<'_>,
        rows: &[usize],
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<(Range<usize>, bool)> {
        let writer = self
            .writer
            .get_mut()
            .map_err(|_| invalid())?
            .as_mut()
            .ok_or_else(invalid)?;
        let checkpoint = || control.checkpoint(0).map_err(ExecutionFailure::from);
        let old = writer.len;
        let mut grew = false;
        let mut full = false;
        for (column, output) in writer.columns.iter_mut().enumerate() {
            checkpoint()?;
            output.nullable |= input.component_binding(column)?.nullable();
        }
        for (i, &row) in rows.iter().enumerate() {
            checkpoint_at(i, &checkpoint)?;
            if !input.input.selected().contains(row) {
                return Err(invariant(ValueViolation::UndefinedRow));
            }
            for (column, output) in writer.columns.iter_mut().enumerate() {
                let extent = if let Some(builder) = output.view.as_mut() {
                    append_view(
                        builder,
                        input,
                        column,
                        row,
                        output.canonical,
                        owner,
                        &mut grew,
                        &checkpoint,
                    )?
                } else {
                    output.width.max(1)
                };
                output.bytes = output.bytes.saturating_add(extent);
                full |= output.bytes >= PAGE_TARGET;
            }
            writer.len += 1;
            if full {
                break;
            }
        }
        for (column, output) in writer.columns.iter_mut().enumerate() {
            if output.view.is_none() {
                output.fixed = Some(fixed_store::append_fixed(
                    output.fixed.take(),
                    input,
                    column,
                    &rows[..writer.len - old],
                    owner,
                    &mut grew,
                    &checkpoint,
                )?);
            }
        }
        // Retain actual contributing creators only on backing growth. This
        // also handles a partition cursor migrating between worker owners.
        if grew {
            writer.storage = writer
                .storage
                .retaining_observed::<ConstructionFailure>(&owner.storage_lifetime(), |layout| {
                    owner.request(layout)
                })?;
        }
        Ok((old..writer.len, full))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn compare_pairs(
        &self,
        input: &PreparedKeyBatch<'_>,
        left: &[usize],
        right: &[usize],
        truth: &mut [u8],
        scratch: &mut CompareScratch,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        let guard = self.writer.lock().map_err(|_| invalid())?;
        let Some(writer) = guard.as_ref() else {
            return self
                .snapshot
                .get()
                .ok_or_else(invalid)?
                .compare_pairs(input, left, right, truth, scratch, owner, checkpoint);
        };
        truth.fill(1);
        for (column, stored) in writer.columns.iter().enumerate() {
            checkpoint()?;
            if let Some(array) = &stored.fixed {
                let (source, mapping) = input.tuples().physical_component(column)?;
                super::pairs::compare_fixed_pairs(
                    source,
                    mapping,
                    left,
                    array,
                    None,
                    right,
                    input.spec.nulls()[column],
                    input.spec.equalities()[column],
                    &input.spec.types()[column],
                    truth,
                    checkpoint,
                )?;
                continue;
            }
            let view = stored.view.as_ref().ok_or_else(invalid)?;
            for (i, ((&row, &other), equal)) in
                left.iter().zip(right).zip(truth.iter_mut()).enumerate()
            {
                checkpoint_at(i, checkpoint)?;
                if *equal == 0 {
                    continue;
                }
                let expected = view
                    .view_value(other)
                    .map_err(ExecutionFailure::from_domain)?;
                *equal = u8::from(if stored.canonical {
                    let frame = expected.ok_or_else(invalid)?;
                    let (source, mapping) = input.tuples().physical_component(column)?;
                    let null = source.is_null(super::pairs::physical_row(mapping, row)?);
                    let stored_null = canonical_component_payload(frame)?.is_none();
                    if null || stored_null {
                        null && stored_null && input.spec.nulls()[column] == NullPolicy::Equal
                    } else {
                        let comparison = canonical_component_forms(frame)?.0;
                        match input.spec.equalities()[column] {
                            KeyEquality::IeeeFloat => {
                                return Err(invariant(ValueViolation::Carrier));
                            }
                            KeyEquality::SqlGrouping(_) | KeyEquality::Variant(_) => input
                                .component_equals::<false>(column, row, comparison, checkpoint)?,
                            KeyEquality::ResultContent => input
                                .component_equals::<true>(column, row, comparison, checkpoint)?,
                        }
                    }
                } else {
                    let source = input.decoded_byte_component(column).ok_or_else(invalid)?;
                    match (
                        source.value(row).map_err(ExecutionFailure::from_domain)?,
                        expected,
                    ) {
                        (None, None) => input.spec.nulls()[column] == NullPolicy::Equal,
                        (Some(a), Some(b)) => identity_bytes_equal(a, b, checkpoint)?,
                        _ => false,
                    }
                });
            }
        }
        checkpoint()
    }
    pub(super) fn payload_bytes(&self, row: usize) -> ExecutionResult<u128> {
        if let Some(snapshot) = self.snapshot.get() {
            return snapshot.payload_bytes(row);
        }
        let guard = self.writer.lock().map_err(|_| invalid())?;
        let Some(writer) = guard.as_ref() else {
            return self.snapshot.get().ok_or_else(invalid)?.payload_bytes(row);
        };
        let mut bytes = 0;
        for column in &writer.columns {
            bytes += match &column.view {
                Some(view) => view
                    .view_value(row)
                    .map_err(ExecutionFailure::from_domain)?
                    .map_or(0, <[u8]>::len),
                None => column.width,
            } as u128;
        }
        Ok(bytes)
    }

    pub(super) fn read(
        &self,
        spec: &KeySpec,
        owner: &dyn InputConstructionOwner,
        host: &Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<&Arc<OwnedKeyBatch>> {
        let mut guard = self.writer.lock().map_err(|_| invalid())?;
        if let Some(writer) = guard.as_ref() {
            let mut columns = vector(owner, writer.columns.len())?;
            for item in &writer.columns {
                control.checkpoint(0)?;
                let view = item
                    .view
                    .as_ref()
                    .map(|builder| {
                        builder
                            .copy_view_observed(
                                &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                                &mut |_| control.checkpoint(0).map_err(ExecutionFailure::from),
                            )
                            .map_err(write_error)
                    })
                    .transpose()?;
                columns.push(ColumnWriter {
                    fixed: item.fixed.clone(),
                    view,
                    ..*item
                });
            }
            let snapshot = Writer {
                columns,
                len: writer.len,
                storage: writer.storage.clone(),
            }
            .finish(spec, owner, host, control)?;
            self.snapshot.set(snapshot).map_err(|_| invalid())?;
            *guard = None;
        }
        self.snapshot.get().ok_or_else(invalid)
    }
    pub(super) fn finish(
        self,
        spec: &KeySpec,
        owner: &dyn InputConstructionOwner,
        host: &Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Arc<OwnedKeyBatch>> {
        if let Some(snapshot) = self.snapshot.into_inner() {
            return Ok(snapshot);
        }
        self.writer
            .into_inner()
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?
            .finish(spec, owner, host, control)
    }
}

#[allow(clippy::too_many_arguments)]
fn append_view(
    builder: &mut ValueBuilder,
    input: &PreparedKeyBatch<'_>,
    column: usize,
    row: usize,
    canonical: bool,
    owner: &dyn InputConstructionOwner,
    grew: &mut bool,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<usize> {
    let mut growth = |layout| {
        *grew = true;
        owner.request(layout).map_err(ExecutionFailure::from)
    };
    let mut work = |_| checkpoint();
    let bytes = if canonical {
        let frame = match input.spec.equalities()[column] {
            KeyEquality::IeeeFloat => return Err(invariant(ValueViolation::Carrier)),
            KeyEquality::SqlGrouping(_) | KeyEquality::Variant(_) => {
                input.encode_component_row::<false, true>(column, row, checkpoint)?
            }
            KeyEquality::ResultContent => {
                input.encode_component_row::<true, true>(column, row, checkpoint)?
            }
        };
        builder
            .append_bytes(&frame, &mut growth, &mut work)
            .map_err(write_error)?;
        frame.len()
    } else {
        let decoded = input.decoded_byte_component(column).ok_or_else(invalid)?;
        if decoded.is_utf8() {
            let value = decoded.string(row).map_err(ExecutionFailure::from_domain)?;
            match value {
                Some(s) => builder.append_str(s, &mut growth, &mut work),
                None => builder.append_null(&mut growth, &mut work),
            }
            .map_err(write_error)?;
            value.map_or(0, str::len)
        } else {
            let value = decoded.value(row).map_err(ExecutionFailure::from_domain)?;
            match value {
                Some(s) => builder.append_bytes(s, &mut growth, &mut work),
                None => builder.append_null(&mut growth, &mut work),
            }
            .map_err(write_error)?;
            value.map_or(0, <[u8]>::len)
        }
    };
    Ok(bytes.saturating_add(std::mem::size_of::<u128>()))
}

fn finish_view(
    builder: ValueBuilder,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<BuiltArray> {
    builder
        .finish_structured_observed(
            &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
            &mut |_| control.checkpoint(0).map_err(ExecutionFailure::from),
            &mut |event| {
                owner
                    .observe(
                        0,
                        &[],
                        crate::exec::chunk::ArrayNormalizationStep::ValueStructure {
                            path: &[],
                            event,
                        },
                    )
                    .map_err(ExecutionFailure::from)
            },
        )
        .map_err(original)
}

impl Writer {
    fn finish(
        self,
        spec: &KeySpec,
        owner: &dyn InputConstructionOwner,
        host: &Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Arc<OwnedKeyBatch>> {
        let checkpoint = || control.checkpoint(0).map_err(ExecutionFailure::from);
        let storage = self
            .storage
            .retaining_observed::<ConstructionFailure>(&owner.storage_lifetime(), |layout| {
                owner.request(layout)
            })?;
        let mut columns = vector(owner, self.columns.len())?;
        for (column, writer) in self.columns.into_iter().enumerate() {
            checkpoint()?;
            let construction = Construction {
                spec,
                column,
                owner,
                host: Arc::clone(host),
                control,
                storage: &storage,
            };
            let base = &spec.types()[column];
            let binding = if base.nullable() == writer.nullable {
                base.clone_observed(checkpoint)?
            } else {
                base.with_nullable_observed::<ConstructionFailure>(
                    writer.nullable,
                    owner.storage_lifetime(),
                    |layout| owner.request(layout),
                    |_| checkpoint().map_err(ConstructionFailure::from),
                )?
            };
            let result = if let Some(builder) = writer.view {
                let layout = builder.layout();
                let built = finish_view(builder, owner, control)?;
                if writer.canonical {
                    let mut pages = vector(owner, 1)?;
                    pages.push(built);
                    Column::Canonical(OwnedCanonicalColumn::from_page(
                        pages,
                        binding,
                        &construction,
                    )?)
                } else {
                    let binding = view_binding(binding, layout, owner, &checkpoint)?;
                    let mut pages = vector(owner, 1)?;
                    pages.push(OwnedByteColumn::from_page(built, binding, &construction)?);
                    let mut locations = vector(owner, self.len)?;
                    for row in 0..self.len {
                        checkpoint_at(row, &checkpoint)?;
                        locations.push(PageRow { page: 0, row });
                    }
                    Column::Bytes { pages, locations }
                }
            } else {
                Column::Fixed(OwnedFixedColumn::from_page(
                    writer.fixed.ok_or_else(invalid)?,
                    binding,
                    &construction,
                )?)
            };
            columns.push(result);
        }
        shared(
            owner,
            OwnedKeyBatch::from_columns(spec, columns, self.len, owner, control)?,
        )
    }
}
pub(super) fn view_binding(
    binding: FunctionValueType,
    layout: ByteLayout,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<FunctionValueType> {
    if super::store::is_nominal_byte(&binding) {
        // Raw private view storage does not change a nominal logical carrier.
        return Ok(binding);
    }
    owner.request(ValueLayout::storage_allocation_layout().map_err(ConstructionFailure::from)?)?;
    let physical = ValueLayout::try_from_normalized_arrow_observed::<super::store::BindingFailure>(
        layout.data_type(),
        owner.storage_lifetime(),
        |_| checkpoint().map_err(super::store::BindingFailure::Caller),
    )
    .map_err(ExecutionFailure::from)?;
    FunctionValueType::try_from_value(binding.value_type().clone(), physical)
        .map_err(|e| ExecutionFailure::from(novarocks_functions::KernelFailure::from(e)))
}

#[cfg(test)]
pub(super) fn copy_test_pages(
    construction: &Construction<'_>,
    input: &PreparedKeyBatch<'_>,
    rows: &[usize],
    layout: ByteLayout,
    canonical: bool,
    target: usize,
) -> ExecutionResult<Vec<BuiltArray>> {
    let Construction {
        owner,
        column,
        control,
        ..
    } = *construction;
    let checkpoint = || control.checkpoint(0).map_err(ExecutionFailure::from);
    let mut pages = Vec::new();
    let mut builder = ValueBuilder::new(layout);
    let mut used = 0usize;
    for &row in rows {
        checkpoint()?;
        if !input.input.selected().contains(row) {
            return Err(invariant(ValueViolation::UndefinedRow));
        }
        if used >= target && !builder.is_empty() {
            super::reserve_push(&mut pages, owner, &checkpoint)?;
            pages.push(finish_view(builder, owner, control)?);
            builder = ValueBuilder::new(layout);
            used = 0;
        }
        used = used.saturating_add(append_view(
            &mut builder,
            input,
            column,
            row,
            canonical,
            owner,
            &mut false,
            &checkpoint,
        )?);
    }
    super::reserve_push(&mut pages, owner, &checkpoint)?;
    pages.push(finish_view(builder, owner, control)?);
    Ok(pages)
}
