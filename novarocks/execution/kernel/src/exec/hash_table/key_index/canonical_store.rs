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

//! Truly complex components keep the existing canonical representation in
//! compact owned byte pages. Encoded bytes never impersonate an Arrow carrier
//! for the separately retained complete List/Struct/Map declaration.

use super::{
    KeyEquality, KeySpec, NullPolicy, PreparedKeyBatch, checkpoint_at, invariant, original,
    reserve_push, vector,
};
use crate::{
    exec::{
        hash_table::key_builder::{
            canonical_component_forms, canonical_component_payload,
            canonical_nullable_equals_with_policy_observed,
        },
        pipeline::operator::InputConstructionOwner,
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use arrow::array::{Array, ArrayRef, BinaryViewArray};
#[cfg(test)]
use novarocks_functions::{AggregateStateAllocator, KernelEvaluationControl};
use novarocks_scalar_types::FunctionValueType;
use novarocks_value_arrays::{
    ValueViolation, batch::OwnedBytesPage, build::BuiltArray, reachability::ReachableRows,
};
use std::sync::Arc;

struct CanonicalPage {
    array: ArrayRef,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Retains the checked OwnedBytesPage custody and defined-row holder; preserve field order."
        )
    )]
    page: OwnedBytesPage,
}
#[derive(Clone, Copy)]
struct Location {
    page: usize,
    row: usize,
    is_null: bool,
}
pub(super) struct OwnedCanonicalColumn {
    pages: Vec<CanonicalPage>,
    locations: Vec<Location>,
    binding: FunctionValueType,
    spec: KeySpec,
    column: usize,
}
/// An explicitly encoded read. Array materialization belongs to the original
/// canonical constructor under the caller's signed output and real creator.
#[cfg(test)]
pub(super) struct CanonicalKeyRead<'a> {
    pub(super) binding: &'a FunctionValueType,
    pub(super) payload: Option<&'a [u8]>,
}
impl OwnedCanonicalColumn {
    pub(super) const fn coordinate_bytes() -> usize {
        std::mem::size_of::<Location>() + std::mem::size_of::<u128>()
    }

    pub(super) fn from_page(
        built: Vec<BuiltArray>,
        binding: FunctionValueType,
        construction: &super::tail::Construction<'_>,
    ) -> ExecutionResult<Self> {
        let owner = construction.owner;
        let checkpoint = || {
            construction
                .control
                .checkpoint(0)
                .map_err(ExecutionFailure::from)
        };
        checkpoint()?;
        super::owned_batch::validate_binding(
            construction.spec,
            construction.column,
            &binding,
            &checkpoint,
        )?;
        let expected = construction
            .spec
            .types()
            .get(construction.column)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        if !expected
            .typed_binding()
            .layout()
            .equals_observed(binding.typed_binding().layout(), &checkpoint)?
        {
            return Err(invariant(ValueViolation::Layout));
        }
        let mut pages = vector(owner, built.len())?;
        let mut locations = Vec::new();
        for (page, mut built) in built.into_iter().enumerate() {
            checkpoint()?;
            let values = built
                .array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| invariant(ValueViolation::Carrier))?;
            for row in 0..values.len() {
                checkpoint_at(row, &checkpoint)?;
                if values.is_null(row) {
                    return Err(invariant(ValueViolation::Carrier));
                }
                let is_null = canonical_component_payload(values.value(row))?.is_none();
                if is_null && !binding.nullable() {
                    return Err(invariant(ValueViolation::RequiredNull));
                }
                reserve_push(&mut locations, owner, &checkpoint)?;
                locations.push(Location { page, row, is_null });
            }
            built.array = super::store::retain_created_array(
                built.array,
                &binding,
                construction.storage,
                Arc::clone(&construction.host),
                construction.control,
            )?;
            let array = Arc::clone(&built.array);
            let defined = ReachableRows::all(array.len())
                .materialize_observed(
                    &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                    &mut |_| checkpoint(),
                )
                .map_err(original)?;
            let page = OwnedBytesPage::new(
                built,
                defined,
                &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                &mut |_| checkpoint(),
            )
            .map_err(original)?;
            pages.push(CanonicalPage { array, page });
        }
        checkpoint()?;
        Ok(Self {
            pages,
            locations,
            binding,
            spec: construction.spec.clone(),
            column: construction.column,
        })
    }
    #[cfg(test)]
    pub(super) fn copy_selected(
        input: &PreparedKeyBatch<'_>,
        column: usize,
        rows: &[usize],
        owner: &dyn InputConstructionOwner,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Self> {
        Self::copy_selected_for_target(
            input,
            column,
            rows,
            owner,
            host,
            control,
            super::tail::PAGE_TARGET,
        )
    }
    #[cfg(test)]
    pub(super) fn copy_selected_for_target(
        input: &PreparedKeyBatch<'_>,
        column: usize,
        rows: &[usize],
        owner: &dyn InputConstructionOwner,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
        target: usize,
    ) -> ExecutionResult<Self> {
        let construction = super::tail::Construction {
            spec: &input.spec,
            column,
            owner,
            host,
            control,
            storage: &owner.storage_lifetime(),
        };
        let pages = super::tail::copy_test_pages(
            &construction,
            input,
            rows,
            novarocks_value_arrays::ByteLayout::BinaryView,
            true,
            target,
        )?;
        Self::from_page(
            pages,
            input.component_binding(column)?.clone(),
            &construction,
        )
    }
    #[cfg(test)]
    pub(super) fn page_count(&self) -> usize {
        self.pages.len()
    }
    pub(super) fn len(&self) -> usize {
        self.locations.len()
    }
    pub(super) fn encoded_len(&self, row: usize) -> ExecutionResult<usize> {
        let location = self.locations[row];
        Ok(self.pages[location.page]
            .values()?
            .value(location.row)
            .len())
    }

    pub(super) fn append_reads<'a>(
        &'a self,
        requests: &[super::read::ReadRequest],
        output: &mut Vec<super::read::KeyReadPage<'a>>,
        owner: &dyn InputConstructionOwner,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        super::read::append_pages(
            requests,
            |row| {
                let pos = self
                    .locations
                    .get(row)
                    .ok_or_else(|| invariant(ValueViolation::Bounds))?;
                Ok((pos.page, pos.row))
            },
            |page| {
                let data = self
                    .pages
                    .get(page)
                    .ok_or_else(|| invariant(ValueViolation::Bounds))?;
                Ok(super::read::KeyReadValues::Canonical {
                    encoded: data.values()?,
                    logical_binding: &self.binding,
                })
            },
            output,
            owner,
            checkpoint,
        )
    }
    #[cfg(test)]
    pub(super) fn read(&self, row: usize) -> ExecutionResult<CanonicalKeyRead<'_>> {
        let location = self
            .locations
            .get(row)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        let page = self
            .pages
            .get(location.page)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        let values = page.values()?;
        if location.row >= page.page.len() {
            return Err(invariant(ValueViolation::Bounds));
        }
        Ok(CanonicalKeyRead {
            binding: &self.binding,
            payload: canonical_component_payload(values.value(location.row))?,
        })
    }
    /// Ordered input logical rows and owned row coordinates. On failure the
    /// caller discards the whole output, including any completed prefix.
    pub(super) fn compare_pairs(
        &self,
        input: &PreparedKeyBatch<'_>,
        column: usize,
        input_rows: &[usize],
        owned_rows: &[usize],
        output: &mut [u8],
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        checkpoint()?;
        if column != self.column
            || !self.spec.same_instance(&input.spec)
            || input_rows.len() != owned_rows.len()
            || input_rows.len() != output.len()
        {
            return Err(invariant(ValueViolation::Layout));
        }
        match self.spec.equalities()[column] {
            KeyEquality::IeeeFloat => Err(invariant(ValueViolation::Carrier)),
            KeyEquality::SqlGrouping(_) | KeyEquality::Variant(_) => self
                .compare_with_policy::<false>(
                    input, column, input_rows, owned_rows, output, checkpoint,
                ),
            KeyEquality::ResultContent => self.compare_with_policy::<true>(
                input, column, input_rows, owned_rows, output, checkpoint,
            ),
        }
    }
    fn compare_with_policy<const CONTENT: bool>(
        &self,
        input: &PreparedKeyBatch<'_>,
        column: usize,
        input_rows: &[usize],
        owned_rows: &[usize],
        output: &mut [u8],
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        let (source, mapping) = input.tuples().physical_component(column)?;
        let nulls_equal = self.spec.nulls()[column] == NullPolicy::Equal;
        let mut cached: Option<(usize, &BinaryViewArray)> = None;
        for (i, ((&row, &owned_row), out)) in input_rows
            .iter()
            .zip(owned_rows)
            .zip(output.iter_mut())
            .enumerate()
        {
            checkpoint_at(i, checkpoint)?;
            if !input.input.selected().contains(row) {
                return Err(invariant(ValueViolation::UndefinedRow));
            }
            let physical = super::pairs::physical_row(mapping, row)?;
            let stored = self
                .locations
                .get(owned_row)
                .ok_or_else(|| invariant(ValueViolation::Bounds))?;
            let input_null = source.is_null(physical);
            *out = if input_null || stored.is_null {
                u8::from(input_null && stored.is_null && nulls_equal)
            } else {
                // Candidate collection groups by owned page. Bind the concrete
                // encoded carrier at page boundaries, not inside a bool table
                // callback or by re-decoding the entire store.
                if cached.is_none_or(|(page, _)| page != stored.page) {
                    let page = self
                        .pages
                        .get(stored.page)
                        .ok_or_else(|| invariant(ValueViolation::Bounds))?;
                    cached = Some((stored.page, page.values()?));
                }
                let encoded = cached.expect("bound owned page").1;
                if stored.row >= encoded.len() {
                    return Err(invariant(ValueViolation::Bounds));
                }
                let comparison = canonical_component_forms(encoded.value(stored.row))?.0;
                if input.spec.uses_variant(column) || input.uses_unordered_map(column)? {
                    u8::from(
                        input.component_equals::<CONTENT>(column, row, comparison, checkpoint)?,
                    )
                } else {
                    u8::from(canonical_nullable_equals_with_policy_observed::<CONTENT>(
                        source,
                        physical,
                        Some(self.binding.value_type()),
                        comparison,
                        checkpoint,
                    )?)
                }
            };
        }
        checkpoint()
    }
}
impl CanonicalPage {
    fn values(&self) -> ExecutionResult<&BinaryViewArray> {
        self.array
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .ok_or_else(|| invariant(ValueViolation::Carrier))
    }
}
