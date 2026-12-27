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

//! Immutable key backing. Byte representatives are copied through the public
//! value builder. New payload and its actual creator survive every Arrow alias.

use super::{KeySpec, NullPolicy, PreparedKeyBatch, invariant, original};
#[cfg(test)]
use crate::exec::pipeline::operator::InputConstructionOwner;
use crate::{
    exec::chunk::ChunkConstructionFailure,
    runtime::task::{ExecutionFailure, ExecutionResult},
};
#[cfg(test)]
use arrow::array::Array;
use arrow::array::ArrayRef;
use novarocks_functions::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, SourceBackingOwner,
    opaque_memory::OpaqueRetainedCharge, retain_source_backing, source_custody_prefix_facts,
};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use novarocks_value_arrays::{
    ByteLayout, ValueViolation,
    batch::{OwnedBytesPage, compare::compare_owned_pairs_into},
    build::BuiltArray,
    hash_eq::NullEquality,
    reachability::ReachableRows,
};
use std::sync::Arc;

pub(super) struct OwnedByteColumn {
    array: ArrayRef,
    binding: FunctionValueType,
    spec: KeySpec,
    column: usize,
    page: OwnedBytesPage,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Retains the real byte-column creator and raw nominal storage holder; preserve drop order."
        )
    )]
    storage: ValueTypeStorageLifetime,
}
/// Nominal byte values may use raw private view storage, but that storage is
/// never a legal replacement for their separately retained logical carrier.
pub(super) fn is_nominal_byte(binding: &FunctionValueType) -> bool {
    binding.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical
        && ByteLayout::from_data_type(binding.data_type()).is_some()
}
struct KeyColumnCreator {
    _binding: FunctionValueType,
    _storage: ValueTypeStorageLifetime,
}
impl OwnedByteColumn {
    pub(super) fn from_page(
        mut built: BuiltArray,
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
        let logical = ByteLayout::from_data_type(binding.data_type())
            .ok_or_else(|| invariant(ValueViolation::Carrier))?;
        let raw = ByteLayout::from_data_type(built.array.data_type())
            .filter(|layout| layout.is_view())
            .ok_or_else(|| invariant(ValueViolation::Carrier))?;
        if logical.is_utf8() != raw.is_utf8()
            || (!is_nominal_byte(&binding) && binding.data_type() != built.array.data_type())
        {
            return Err(invariant(ValueViolation::Carrier));
        }
        if !binding.nullable() && built.array.null_count() != 0 {
            return Err(invariant(ValueViolation::RequiredNull));
        }
        let storage = construction.storage.clone();
        built.array = retain_created_array(
            built.array,
            &binding,
            &storage,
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
        checkpoint()?;
        Ok(Self {
            array,
            binding,
            spec: construction.spec.clone(),
            column: construction.column,
            page,
            storage,
        })
    }
    #[cfg(test)]
    pub(super) fn page_target_for_test() -> usize {
        super::tail::PAGE_TARGET
    }
    #[cfg(test)]
    pub(super) fn copy_pages(
        input: &PreparedKeyBatch<'_>,
        column: usize,
        rows: &[usize],
        owner: &dyn InputConstructionOwner,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Vec<Self>> {
        let source = input
            .bytes(column)?
            .ok_or_else(|| invariant(ValueViolation::Carrier))?;
        let layout = if source.is_utf8() {
            ByteLayout::Utf8View
        } else {
            ByteLayout::BinaryView
        };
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
            layout,
            false,
            super::tail::PAGE_TARGET,
        )?;
        let checkpoint = || control.checkpoint(0).map_err(ExecutionFailure::from);
        let mut result = super::vector(owner, pages.len())?;
        for page in pages {
            let binding = super::tail::view_binding(
                input
                    .component_binding(column)?
                    .clone_observed(checkpoint)?,
                layout,
                owner,
                &checkpoint,
            )?;
            result.push(Self::from_page(page, binding, &construction)?);
        }
        Ok(result)
    }
    pub(super) fn len(&self) -> usize {
        self.page.len()
    }
    pub(super) fn array_ref(&self) -> &ArrayRef {
        &self.array
    }
    pub(super) fn page(&self) -> &OwnedBytesPage {
        &self.page
    }
    #[cfg(test)]
    pub(super) fn array(&self) -> &dyn Array {
        self.array.as_ref()
    }
    pub(super) fn binding(&self) -> &FunctionValueType {
        &self.binding
    }
    #[cfg(test)]
    pub(super) fn storage(&self) -> &ValueTypeStorageLifetime {
        &self.storage
    }
    pub(super) fn compare_pairs(
        &self,
        input: &PreparedKeyBatch<'_>,
        column: usize,
        input_rows: &[usize],
        page_rows: &[usize],
        output: &mut [Option<bool>],
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        checkpoint()?;
        if column != self.column || !self.spec.same_instance(&input.spec) {
            return Err(invariant(ValueViolation::Layout));
        }
        let nulls = match self.spec.nulls()[column] {
            NullPolicy::Equal => NullEquality::Equal,
            NullPolicy::Unmatchable => NullEquality::Unequal,
        };
        let input = input
            .bytes(column)?
            .ok_or_else(|| invariant(ValueViolation::Carrier))?;
        compare_owned_pairs_into(
            &input,
            input_rows,
            &self.page,
            page_rows,
            nulls,
            output,
            &mut |_| checkpoint(),
        )
        .map_err(original)
    }
}

/// Attach only this newly constructed column and its real finite creator.
/// The caller already funded this same array's payload; the supplied original
/// host pays the added custody metadata, never another payload invoice.
pub(super) fn retain_created_array(
    array: ArrayRef,
    binding: &FunctionValueType,
    storage: &ValueTypeStorageLifetime,
    host: Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<ArrayRef> {
    let authority = OpaqueRetainedCharge::try_new(Arc::clone(&host))?;
    let _prefix = authority.reserve_operation(source_custody_prefix_facts().requests().bytes())?;
    let mut work = EvaluationCheckpoints::new(control);
    let creator = SourceBackingOwner::try_from_owned_direct(
        KeyColumnCreator {
            _binding: binding.clone(),
            _storage: storage.clone(),
        },
        host,
        &mut work,
    )?;
    let result = retain_source_backing(array, &creator, control)?;
    work.finish()?;
    Ok(result)
}

pub(super) enum BindingFailure {
    Type(novarocks_scalar_types::ExecutionValueTypeError),
    Caller(ExecutionFailure),
}
impl From<novarocks_scalar_types::ExecutionValueTypeError> for BindingFailure {
    fn from(cause: novarocks_scalar_types::ExecutionValueTypeError) -> Self {
        Self::Type(cause)
    }
}
impl From<BindingFailure> for ExecutionFailure {
    fn from(cause: BindingFailure) -> Self {
        match cause {
            BindingFailure::Type(cause) => ChunkConstructionFailure::from(cause).into(),
            BindingFailure::Caller(cause) => cause,
        }
    }
}
