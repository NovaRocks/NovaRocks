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

//! Thin tuple policy over the public value algorithms. This module owns
//! column combination and canonical numeric domains, never byte decoding or a
//! second byte hash. Ordinary exchange keeps its original partition mapping.

#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::{alloc::Layout, cell::RefCell, mem::size_of, ops::Range, ptr::NonNull};

use allocator_api2::alloc::{AllocError, Allocator, Global};

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, ListArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::datatypes::{DataType, TimeUnit};
use novarocks_scalar_types::{
    FunctionValueType, KeyRelation, PartitionHashAlgorithm, ValueLogicalType,
    ValueTypeStorageLifetime,
};
use novarocks_value_arrays::{
    ByteLayout, ValueError, ValueFailure, ValueViolation,
    access::ByteSource,
    control::ValueStructure,
    decode::{DecodedBytes, PreparedTemporalArray, ValueConversionContext},
    hash_eq::{
        ByteHashAlgorithm, KeyPreparationFailure, KeyRows, NullHash, PreparedKeyOperations,
        hash_row_observed,
    },
    hydrate::{HydrateOptions, HydrateProjection},
    reachability::ReachableRows,
};

use crate::{
    exec::pipeline::operator::{
        ConstructionFailure, InputConstructionOwner, input_construction::ConstructionScratch,
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};

use super::hash::canonical_f64_bits;

const FNV_SEED: u64 = PartitionHashAlgorithm::EXCHANGE_TUPLE_SEED;
const FNV_PRIME: u64 = 0x100_0000_01b3;
const BYTE_HASH: ByteHashAlgorithm = ByteHashAlgorithm::Fnv1a64 { seed: FNV_SEED };

/// A short borrowed constructor adapter carrying the input's original finite
/// buffer/type responsibility into the current key preparation. No Chunk,
/// runtime, capacity grant or service is retained by the resulting storage.
pub(crate) struct SourceKeyOwner<'a> {
    original: &'a dyn InputConstructionOwner,
    storage: ValueTypeStorageLifetime,
}
pub(crate) fn source_key_owner<'a>(
    source: &crate::exec::chunk::Chunk,
    original: &'a dyn InputConstructionOwner,
) -> ExecutionResult<SourceKeyOwner<'a>> {
    let storage = source.source_storage_lifetime_observed::<ConstructionFailure>(
        original.storage_lifetime(),
        |layout| original.request(layout),
    )?;
    Ok(SourceKeyOwner { original, storage })
}
impl SourceKeyOwner<'_> {
    pub(crate) fn as_ref(&self) -> &dyn InputConstructionOwner {
        self
    }
}
impl InputConstructionOwner for SourceKeyOwner<'_> {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.storage.clone()
    }
    fn request(&self, layout: Layout) -> Result<(), ConstructionFailure> {
        self.original.request(layout)
    }
    fn reserve_scratch(
        &self,
        layout: Layout,
    ) -> Result<ConstructionScratch<'_>, ConstructionFailure> {
        self.original.reserve_scratch(layout)
    }
    fn observe_opaque_upper_bound(&self, bytes: usize) -> Result<(), ConstructionFailure> {
        self.original.observe_opaque_upper_bound(bytes)
    }
    fn observe(
        &self,
        occurrence: usize,
        path: &[crate::exec::chunk::ArrayPathStep],
        step: crate::exec::chunk::ArrayNormalizationStep<'_>,
    ) -> Result<(), ConstructionFailure> {
        self.original.observe(occurrence, path, step)
    }
}

pub(crate) struct TupleHashBatch {
    hashes: Vec<Option<u64>>,
    matchable: Option<Vec<bool>>,
    _storage: ValueTypeStorageLifetime,
}
impl TupleHashBatch {
    pub(crate) fn as_slice(&self) -> &[Option<u64>] {
        &self.hashes
    }

    pub(crate) fn is_matchable(&self, row: usize) -> bool {
        self.matchable.as_ref().is_none_or(|rows| rows[row])
    }
}

/// Base group identities for private aggregate state. The caller stores each
/// selected hash as a bit-preserving BIGINT, before either partition modulus
/// or any execution-local domain mixing.
pub(crate) fn persistent_group_hashes_observed(
    algorithm: PartitionHashAlgorithm,
    arrays: &[ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<TupleHashBatch> {
    checkpoint()?;
    if arrays.len() != key_types.len()
        || algorithm
            != PartitionHashAlgorithm::for_grouping_keys(
                key_types.iter().map(FunctionValueType::data_type),
            )
        || key_types
            .iter()
            .any(|key| !algorithm.supports_partition_value_type(key))
    {
        return Err(invariant(ValueViolation::Layout));
    }
    if arrays.is_empty() {
        return seed_tuple_hashes(selected, owner, checkpoint);
    }
    match algorithm {
        PartitionHashAlgorithm::ExchangeV1 => {
            exchange_v1_hashes_observed(arrays, key_types, selected, conversions, owner, checkpoint)
        }
        PartitionHashAlgorithm::ExchangeV2 => {
            exchange_v2_hashes_observed(arrays, key_types, selected, conversions, owner, checkpoint)
        }
        _ => Err(invariant(ValueViolation::Layout)),
    }
}

fn seed_tuple_hashes(
    selected: &ReachableRows<'_>,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<TupleHashBatch> {
    request::<Option<u64>>(owner, selected.len())?;
    let mut hashes = Vec::new();
    hashes.try_reserve_exact(selected.len()).map_err(|source| {
        ExecutionFailure::from_domain(ValueError::Allocation {
            requested: selected.len().saturating_mul(size_of::<Option<u64>>()),
            source,
        })
    })?;
    hashes.resize(selected.len(), None);
    selected
        .for_each(&mut |row| {
            hashes[row] = Some(FNV_SEED);
            checkpoint()
        })
        .map_err(original_failure)?;
    Ok(TupleHashBatch {
        hashes,
        matchable: None,
        _storage: owner.storage_lifetime(),
    })
}

fn invariant(violation: ValueViolation) -> ExecutionFailure {
    ExecutionFailure::from_domain(ValueError::Invariant(violation))
}
fn original_failure(error: ValueFailure<ExecutionFailure>) -> ExecutionFailure {
    match error {
        ValueFailure::Value(error) => ExecutionFailure::from_domain(error),
        ValueFailure::Caller(error) => error,
    }
}
fn request<T>(owner: &dyn InputConstructionOwner, count: usize) -> ExecutionResult<()> {
    owner.request(Layout::array::<T>(count).map_err(|_| {
        ConstructionFailure::from(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
        )
    })?)?;
    Ok(())
}
fn structure(owner: &dyn InputConstructionOwner, value: ValueStructure) -> ExecutionResult<()> {
    owner.observe(
        0,
        &[],
        crate::exec::chunk::ArrayNormalizationStep::ValueStructure {
            path: &[],
            event: value,
        },
    )?;
    Ok(())
}

fn combine(accumulator: u64, value: u64) -> u64 {
    (accumulator ^ value).wrapping_mul(FNV_PRIME)
}

pub(crate) fn number_partition_leaf_hash(bytes: &[u8]) -> ExecutionResult<u64> {
    let bytes = super::key_builder::checked_number_key_bytes(bytes)?;
    Ok(BYTE_HASH.hash_bytes(bytes))
}

/// One base hash per selected logical row. Excluded rows remain None and their
/// key values are never inspected. Numeric canonicalization and two nested
/// combination steps preserve ExchangeV1's base tuple algorithm;
/// the caller explicitly applies InstanceV1 or DriverV1 after this operation.
/// The exact signed types are required even when a dictionary stores a key.
pub(crate) fn exchange_v1_hashes_observed(
    arrays: &[ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<TupleHashBatch> {
    tuple_hashes_observed::<false>(arrays, key_types, selected, conversions, owner, checkpoint)
}

/// Ordinary exchange V2 uses the same typed combination, with unordered MAP
/// identity on the affected components. The network sender applies ordinary
/// modulo; a local exchange mixes with DriverV1 first.
pub(crate) fn exchange_v2_hashes_observed(
    arrays: &[ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<TupleHashBatch> {
    tuple_hashes_observed::<true>(arrays, key_types, selected, conversions, owner, checkpoint)
}

/// Caller-owned growth for the semantic Variant cursor. The hash author
/// advances actual selected values; this preserves a refusal from their Work.
#[derive(Clone, Copy)]
struct VariantHashAllocator<'a> {
    owner: &'a dyn InputConstructionOwner,
    refusal: &'a RefCell<Option<ConstructionFailure>>,
}

// SAFETY: every returned block comes from Global; clones release it through
// the same allocator. Growth uses Allocator's allocate/copy/release sequence.
unsafe impl Allocator for VariantHashAllocator<'_> {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if let Err(cause) = self.owner.request(layout) {
            *self.refusal.borrow_mut() = Some(cause);
            return Err(AllocError);
        }
        Global.allocate(layout)
    }

    unsafe fn deallocate(&self, pointer: NonNull<u8>, layout: Layout) {
        // SAFETY: this trait implementation allocates through Global.
        unsafe { Global.deallocate(pointer, layout) };
    }
}

/// The two Variant algorithms use the same typed hash. Placement owns the
/// consumer-specific policy for an independent occurrence.
pub(crate) fn variant_tuple_hashes_observed(
    arrays: &[ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    _conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<TupleHashBatch> {
    checkpoint()?;
    if arrays.is_empty()
        || arrays.len() != key_types.len()
        || arrays.iter().any(|array| array.len() != selected.len())
    {
        return Err(invariant(ValueViolation::Layout));
    }
    let mut hashes = allocate_partition_vector::<Option<u64>>(owner, selected.len())?;
    hashes.resize(selected.len(), None);
    let mut matchable = allocate_partition_vector::<bool>(owner, selected.len())?;
    matchable.resize(selected.len(), true);
    let mut work = |_| checkpoint();
    let refusal = RefCell::new(None);
    let allocator = VariantHashAllocator {
        owner,
        refusal: &refusal,
    };
    let mut hash_leaf =
        |variant: novarocks_value_arrays::variant::VariantRef<'_>,
         work: &mut novarocks_value_arrays::control::Work<'_, ExecutionFailure>| {
            let result = novarocks_functions::variant_value::relation::hash_in(
                variant, BYTE_HASH, &allocator, work,
            );
            match refusal.borrow_mut().take() {
                Some(cause) => Err(ValueFailure::Caller(cause.into())),
                None => result,
            }
        };
    for (array, ty) in arrays.iter().zip(key_types) {
        let ops = PreparedKeyOperations::prepare_with_variant_leaves_observed(
            ty,
            KeyRelation::Equal,
            true,
            &mut work,
        )
        .map_err(|error| match error {
            KeyPreparationFailure::Unsupported(_) => invariant(ValueViolation::Layout),
            KeyPreparationFailure::Caller(cause) => cause,
        })?;
        let bound = ops
            .bind_observed(array, KeyRows::All, &mut work)
            .map_err(original_failure)?;
        selected
            .for_each(&mut |row| {
                let key = ops
                    .hash_with_variant(&bound, row, &mut work, &mut hash_leaf)
                    .map_err(original_failure)?;
                hashes[row] = Some(combine(hashes[row].unwrap_or(FNV_SEED), key.hash));
                matchable[row] &= key.matchable;
                checkpoint()
            })
            .map_err(original_failure)?;
    }
    Ok(TupleHashBatch {
        hashes,
        matchable: Some(matchable),
        _storage: owner.storage_lifetime(),
    })
}

fn allocate_partition_vector<T>(
    owner: &dyn InputConstructionOwner,
    rows: usize,
) -> ExecutionResult<Vec<T>> {
    request::<T>(owner, rows)?;
    let mut values = Vec::new();
    values.try_reserve_exact(rows).map_err(|source| {
        ExecutionFailure::from_domain(ValueError::Allocation {
            requested: rows.saturating_mul(size_of::<T>()),
            source,
        })
    })?;
    Ok(values)
}

fn tuple_hashes_observed<const UNORDERED_MAP: bool>(
    arrays: &[ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<TupleHashBatch> {
    checkpoint()?;
    if arrays.is_empty() || arrays.len() != key_types.len() {
        return Err(invariant(ValueViolation::Layout));
    }
    let TupleHashBatch {
        mut hashes,
        matchable,
        _storage: storage,
    } = seed_tuple_hashes(selected, owner, checkpoint)?;
    for (array, ty) in arrays.iter().zip(key_types) {
        if array.len() != selected.len() {
            return Err(invariant(ValueViolation::Bounds));
        }
        if needs_nested_normalization(array, ty) {
            let normalized = normalize_nested_selected(
                array,
                ty,
                selected,
                conversions,
                owner,
                checkpoint,
                false,
            )?;
            request::<Option<u64>>(owner, normalized.rows.len())?;
            let mut compact = normalized
                .rows
                .iter()
                .map(|&row| hashes[row])
                .collect::<Vec<_>>();
            append_column::<UNORDERED_MAP>(
                &normalized.array,
                ty,
                &ReachableRows::all(normalized.rows.len()),
                &mut compact,
                conversions,
                owner,
                checkpoint,
            )?;
            for (&row, hash) in normalized.rows.iter().zip(compact) {
                hashes[row] = hash;
            }
        } else {
            append_column::<UNORDERED_MAP>(
                array,
                ty,
                selected,
                &mut hashes,
                conversions,
                owner,
                checkpoint,
            )?;
        }
    }
    checkpoint()?;
    Ok(TupleHashBatch {
        hashes,
        matchable,
        _storage: storage,
    })
}

fn append_column<const UNORDERED_MAP: bool>(
    array: &ArrayRef,
    ty: &FunctionValueType,
    selected: &ReachableRows<'_>,
    hashes: &mut [Option<u64>],
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    checkpoint()?;
    if array.len() != selected.len() {
        return Err(invariant(ValueViolation::Bounds));
    }
    let storage = owner.storage_lifetime();
    let dictionary = matches!(array.data_type(), DataType::Dictionary(..));
    if !dictionary && array.data_type() != ty.data_type() {
        return Err(invariant(ValueViolation::Layout));
    }
    let byte_layout = ByteLayout::from_data_type(ty.data_type());
    if dictionary && !byte_layout.is_some_and(ByteLayout::is_utf8) {
        return Err(invariant(ValueViolation::Dictionary));
    }
    if let Some(declaration) = ty.value_type().temporal() {
        let values = PreparedTemporalArray::bind(declaration, array.as_ref(), ty.nullable())
            .map_err(ExecutionFailure::from_domain)?;
        for (row, hash) in hashes.iter_mut().enumerate() {
            if row.is_multiple_of(256) {
                checkpoint()?;
            }
            if let Some(accumulator) = hash {
                let key = values
                    .relation_key(row)
                    .map_err(ExecutionFailure::from_domain)?;
                let leaf = key.map_or(0, |key| BYTE_HASH.hash_bytes(&key.order_bytes()));
                *accumulator = combine(*accumulator, combine(FNV_SEED, leaf));
            }
        }
    } else if let Some(layout) = byte_layout {
        let source = ByteSource::parse(array, layout, None)
            .map_err(ExecutionFailure::from_domain)?
            .with_storage(&storage);
        let decoded = conversions
            .decode_structured_observed(
                &source,
                selected,
                &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                &mut |_| checkpoint(),
                &mut |value| structure(owner, value),
            )
            .map_err(original_failure)?;
        for (row, hash) in hashes.iter_mut().enumerate() {
            if row.is_multiple_of(256) {
                checkpoint()?;
            }
            let Some(accumulator) = hash.as_mut() else {
                continue;
            };
            let value = decoded.value(row).map_err(ExecutionFailure::from_domain)?;
            if value.is_none() && !ty.nullable() {
                return Err(invariant(ValueViolation::RequiredNull));
            }
            let leaf = match value {
                None => 0,
                Some(bytes) if ty.logical_type() == ValueLogicalType::Number => {
                    number_partition_leaf_hash(bytes)?
                }
                Some(_) => hash_row_observed(
                    &decoded,
                    row,
                    BYTE_HASH,
                    NullHash::PreserveSeed,
                    &mut |_| checkpoint(),
                )
                .map_err(original_failure)?,
            };
            let component = combine(FNV_SEED, leaf);
            *accumulator = combine(*accumulator, component);
        }
    } else if matches!(array.data_type(), DataType::List(field)
            if matches!(field.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::Int32))
    {
        if !ty.nullable() {
            selected
                .for_each(&mut |row| {
                    if array.is_null(row) {
                        Err(invariant(ValueViolation::RequiredNull))
                    } else {
                        Ok(())
                    }
                })
                .map_err(original_failure)?;
        }
        hash_list(array, selected, hashes, conversions, owner, checkpoint)?;
    } else {
        let semantic = ty.value_type();
        if UNORDERED_MAP && super::key_builder::contains_map(semantic) {
            return super::key_builder::hash_map_identity_column_observed(
                array,
                semantic,
                hashes,
                &|layout| owner.request(layout).map_err(ExecutionFailure::from),
                checkpoint,
                |accumulator, leaf| combine(accumulator, combine(FNV_SEED, leaf.unwrap_or(0))),
            );
        }
        let typed_children = semantic.contains_temporal() || semantic.contains_number_leaf();
        for (row, hash) in hashes.iter_mut().enumerate() {
            if row.is_multiple_of(256) {
                checkpoint()?;
            }
            let Some(accumulator) = hash.as_mut() else {
                continue;
            };
            if normalized_root_is_null(array.as_ref(), row) && !ty.nullable() {
                return Err(invariant(ValueViolation::RequiredNull));
            }
            let leaf = if typed_children {
                super::key_builder::canonical_typed_group_key_hash_observed(
                    array, row, semantic, false, checkpoint,
                )?
            } else {
                primitive_hash(array, row, checkpoint)?
            };
            *accumulator = combine(*accumulator, combine(FNV_SEED, leaf.unwrap_or(0)));
        }
    }
    Ok(())
}

/// Only for physical roots after encoded byte sources have been decoded by
/// their original author. Arrow NullArray has no validity buffer, so is_null
/// alone does not express the logical NULL of that carrier.
pub(crate) fn normalized_root_is_null(array: &dyn arrow::array::Array, row: usize) -> bool {
    matches!(array.data_type(), DataType::Null) || array.is_null(row)
}

struct NormalizedNested {
    array: ArrayRef,
    rows: Vec<usize>,
    row_map: Vec<usize>,
}
fn needs_nested_normalization(array: &ArrayRef, ty: &FunctionValueType) -> bool {
    array.data_type() != ty.data_type()
        && matches!(
            ty.data_type(),
            DataType::List(_) | DataType::Struct(_) | DataType::Map(..)
        )
}
fn normalize_nested_selected(
    array: &ArrayRef,
    ty: &FunctionValueType,
    selected: &ReachableRows<'_>,
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
    project_byte_layouts: bool,
) -> ExecutionResult<NormalizedNested> {
    use novarocks_functions::selected_copy::{self, CopyConstructionError, CopyIndexView};
    use novarocks_value_arrays::hydrate::HydratePlan;
    request::<usize>(owner, selected.len())?;
    request::<u32>(owner, selected.len())?;
    request::<usize>(owner, selected.len())?;
    let mut row_map = vec![usize::MAX; selected.len()];
    let mut rows = Vec::new();
    let mut indices = Vec::new();
    rows.try_reserve_exact(selected.len()).map_err(|source| {
        ExecutionFailure::from_domain(ValueError::Allocation {
            requested: selected.len().saturating_mul(size_of::<usize>()),
            source,
        })
    })?;
    indices
        .try_reserve_exact(selected.len())
        .map_err(|source| {
            ExecutionFailure::from_domain(ValueError::Allocation {
                requested: selected.len().saturating_mul(size_of::<u32>()),
                source,
            })
        })?;
    selected
        .for_each(&mut |row| {
            checkpoint()?;
            indices.push(u32::try_from(row).map_err(|_| invariant(ValueViolation::Bounds))?);
            row_map[row] = rows.len();
            rows.push(row);
            Ok(())
        })
        .map_err(original_failure)?;
    let mut request = |layout| owner.request(layout).map_err(ExecutionFailure::from);
    let mut opaque = |bytes| {
        owner
            .observe_opaque_upper_bound(bytes)
            .map_err(ExecutionFailure::from)
    };
    let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
        owner.storage_lifetime(),
        &mut request,
        &mut opaque,
    );
    // This is one selected batch projection, not one Arrow publication per key.
    checkpoint()?;
    let indices = arrow::array::UInt32Array::from(indices);
    selected_copy::preflight_take_construction_unified_observed(
        array.as_ref(),
        CopyIndexView::UInt32(&indices),
        &mut creation,
        &mut |_| checkpoint(),
    )
    .map_err(|error| match error {
        CopyConstructionError::Creator(cause) => cause,
        CopyConstructionError::Resource(cause) => ConstructionFailure::Resource(cause).into(),
        CopyConstructionError::Copy(cause) => cause.into_kernel().into(),
    })?;
    let compact = arrow::compute::take(array.as_ref(), &indices, None).map_err(|error| {
        ExecutionFailure::from(
            novarocks_functions::array_projection::ArrayProjectionFailure::Arrow {
                operation:
                    novarocks_functions::array_projection::ArrayProjectionOperation::RebuildArray,
                source: error,
            },
        )
    })?;
    let storage = owner.storage_lifetime();
    let mut observe = |event: novarocks_value_arrays::hydrate::HydrateEvent<'_>| {
        novarocks_functions::array_projection::observe_value_hydration(event, &mut |step| {
            owner.observe(0, &[], step).map_err(ExecutionFailure::from)
        })
    };
    let mut growth = |layout| owner.request(layout).map_err(ExecutionFailure::from);
    let plan = HydratePlan::plan_with_options_and_storage_observed(
        &compact,
        ty.typed_binding(),
        HydrateOptions {
            // Exchange ingress preserves wider physical child flags and the
            // separately signed value binding. Rebuild the frozen carrier for
            // the key codec after checking the selected logical values.
            projection: HydrateProjection::PermissivePhysicalNullability {
                project_byte_layouts,
            },
            ..HydrateOptions::default()
        },
        conversions,
        &storage,
        &mut |_, _| false,
        &mut growth,
        &mut |_| checkpoint(),
        &mut observe,
    )
    .map_err(original_failure)?;
    plan.require_complete()
        .map_err(ExecutionFailure::from_domain)?;
    let array = plan
        .execute_observed(
            conversions,
            &mut growth,
            &mut |_| checkpoint(),
            &mut observe,
        )
        .map_err(original_failure)?;
    checkpoint()?;
    Ok(NormalizedNested {
        array,
        rows,
        row_map,
    })
}

fn primitive_hash(
    array: &ArrayRef,
    row: usize,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<Option<u64>> {
    if array.is_null(row) {
        return Ok(None);
    }
    macro_rules! hash {
        ($array:ty, $bytes:expr) => {{
            let value = array
                .as_any()
                .downcast_ref::<$array>()
                .ok_or_else(|| invariant(ValueViolation::Carrier))?
                .value(row);
            let bytes = $bytes(value);
            Some(BYTE_HASH.hash_bytes(&bytes))
        }};
    }
    Ok(match array.data_type() {
        DataType::Null => None,
        DataType::Boolean => Some(u64::from(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| invariant(ValueViolation::Carrier))?
                .value(row),
        )),
        // canonicalization widens signed integers and floats before
        // hashing. No temporary Arrow cast array is needed for a scalar loan.
        DataType::Int8 => hash!(Int8Array, |v: i8| i64::from(v).to_le_bytes()),
        DataType::Int16 => hash!(Int16Array, |v: i16| i64::from(v).to_le_bytes()),
        DataType::Int32 => hash!(Int32Array, |v: i32| i64::from(v).to_le_bytes()),
        DataType::Int64 => hash!(Int64Array, |v: i64| v.to_le_bytes()),
        DataType::Float32 => hash!(Float32Array, |v: f32| canonical_f64_bits(f64::from(v))
            .to_le_bytes()),
        DataType::Float64 => hash!(Float64Array, |v: f64| canonical_f64_bits(v).to_le_bytes()),
        DataType::Date32 => hash!(Date32Array, |v: i32| v.to_le_bytes()),
        DataType::Timestamp(TimeUnit::Second, _) => {
            hash!(TimestampSecondArray, |v: i64| v.to_le_bytes())
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            hash!(TimestampMillisecondArray, |v: i64| v.to_le_bytes())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            hash!(TimestampMicrosecondArray, |v: i64| v.to_le_bytes())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            hash!(TimestampNanosecondArray, |v: i64| v.to_le_bytes())
        }
        DataType::Decimal128(..) => hash!(Decimal128Array, |v: i128| v.to_le_bytes()),
        DataType::Decimal256(..) => {
            hash!(Decimal256Array, |v: arrow::datatypes::i256| v.to_le_bytes())
        }
        DataType::FixedSizeBinary(16) => {
            let array = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| invariant(ValueViolation::Carrier))?;
            let bytes: [u8; 16] = array
                .value(row)
                .try_into()
                .map_err(|_| invariant(ValueViolation::Layout))?;
            Some(BYTE_HASH.hash_bytes(&i128::from_be_bytes(bytes).to_le_bytes()))
        }
        // Nested grouping serialization remains its existing consumer author;
        // this adapter never introduces another nested value representation.
        DataType::List(_) | DataType::Struct(_) | DataType::Map(..) => {
            super::key_builder::canonical_group_key_fnv_hash_observed(array, row, checkpoint)?
        }
        _ => return Err(invariant(ValueViolation::Carrier)),
    })
}

// The historical algorithm specializes these two list domains. Keep
// that policy while borrowing all SQL byte interpretation from value-arrays.
fn hash_list(
    array: &ArrayRef,
    selected: &ReachableRows<'_>,
    hashes: &mut [Option<u64>],
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    let list = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| invariant(ValueViolation::Carrier))?;
    let children = list.values();
    let storage = owner.storage_lifetime();
    let text_layout = match children.data_type() {
        DataType::Utf8 => Some(ByteLayout::Utf8),
        DataType::Utf8View => Some(ByteLayout::Utf8View),
        _ => None,
    };
    let decoded = if let Some(layout) = text_layout {
        let reachable = ReachableRows::List32 {
            parent: selected,
            offsets: list.value_offsets(),
            validity: list.nulls(),
            child_len: children.len(),
        };
        let source = ByteSource::parse(children, layout, None)
            .map_err(ExecutionFailure::from_domain)?
            .with_storage(&storage);
        Some(
            conversions
                .decode_structured_observed(
                    &source,
                    &reachable,
                    &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                    &mut |_| checkpoint(),
                    &mut |value| structure(owner, value),
                )
                .map_err(original_failure)?,
        )
    } else {
        None
    };
    for (row, hash) in hashes.iter_mut().enumerate() {
        if row.is_multiple_of(256) {
            checkpoint()?;
        }
        let Some(accumulator) = hash.as_mut() else {
            continue;
        };
        checkpoint()?;
        let leaf = if list.is_null(row) {
            0
        } else {
            let start = list.value_offsets()[row] as usize;
            let end = list.value_offsets()[row + 1] as usize;
            let mut value = combine(
                FNV_SEED,
                BYTE_HASH.hash_bytes(&((end - start) as u64).to_le_bytes()),
            );
            for child in start..end {
                if child.is_multiple_of(256) {
                    checkpoint()?;
                }
                let part = if let Some(decoded) = &decoded {
                    if decoded
                        .value(child)
                        .map_err(ExecutionFailure::from_domain)?
                        .is_none()
                    {
                        0
                    } else {
                        hash_row_observed(
                            decoded,
                            child,
                            BYTE_HASH,
                            NullHash::PreserveSeed,
                            &mut |_| checkpoint(),
                        )
                        .map_err(original_failure)?
                    }
                } else {
                    let values = children
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| invariant(ValueViolation::Carrier))?;
                    if values.is_null(child) {
                        0
                    } else {
                        BYTE_HASH.hash_bytes(&values.value(child).to_le_bytes())
                    }
                };
                value = combine(value, part);
            }
            value
        };
        *accumulator = combine(*accumulator, combine(FNV_SEED, leaf));
    }
    Ok(())
}

/// Source-backed byte views plus the original canonical primitive/nested
/// encoder. Tuple framing belongs to this consumer; retained keys own only
/// their canonical bytes, never a newly published Arrow array per key.
/// Owns only prepared columns and their original finite custody. It can move
/// into an immutable input page without keeping references into that page.
pub(crate) struct CanonicalTupleStorage {
    bytes: Vec<Option<DecodedBytes>>,
    normalized: Vec<Option<NormalizedNested>>,
    _storage: ValueTypeStorageLifetime,
}
impl CanonicalTupleStorage {
    pub(crate) fn view<'a>(&'a self, arrays: &'a [ArrayRef]) -> CanonicalTupleView<'a> {
        CanonicalTupleView {
            arrays,
            storage: self,
        }
    }
    pub(crate) fn decoded_component(&self, column: usize) -> Option<&DecodedBytes> {
        self.bytes.get(column).and_then(Option::as_ref)
    }
}
pub(crate) struct CanonicalTupleView<'a> {
    arrays: &'a [ArrayRef],
    storage: &'a CanonicalTupleStorage,
}
struct RootNullComponent<'a> {
    array: &'a ArrayRef,
    len: usize,
    decoded: Option<&'a DecodedBytes>,
    row_map: Option<&'a [usize]>,
}
impl RootNullComponent<'_> {
    fn row(&self, row: usize) -> ExecutionResult<usize> {
        let row = match self.row_map {
            Some(rows) => *rows
                .get(row)
                .filter(|&&row| row != usize::MAX)
                .ok_or_else(|| invariant(ValueViolation::Bounds))?,
            None => row,
        };
        if row >= self.len {
            return Err(invariant(ValueViolation::Bounds));
        }
        Ok(row)
    }
    fn is_null(&self, row: usize) -> ExecutionResult<bool> {
        let row = self.row(row)?;
        match self.decoded {
            Some(decoded) => decoded
                .value(row)
                .map_err(ExecutionFailure::from_domain)
                .map(|value| value.is_none()),
            None => Ok(normalized_root_is_null(self.array.as_ref(), row)),
        }
    }
}

/// The source rows of a requested occurrence batch, in occurrence order.
#[derive(Clone)]
pub(crate) enum OccurrenceRows<'a> {
    /// Consecutive occurrences of a whole page are its own physical rows.
    Range(Range<usize>),
    /// Each occurrence names an ordinal in the page's ascending distinct rows.
    Mapped {
        rows: &'a [usize],
        ordinals: &'a [usize],
    },
}
impl OccurrenceRows<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Range(range) => range.len(),
            Self::Mapped { ordinals, .. } => ordinals.len(),
        }
    }
}

/// Only coordinate mapping and the already-bound component's original NULL
/// access run per occurrence. This allocates no row or value representation.
fn or_component_root_nulls(
    occurrences: &OccurrenceRows<'_>,
    output: &mut [bool],
    is_null: impl FnMut(usize) -> ExecutionResult<bool>,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    match occurrences {
        OccurrenceRows::Range(range) => {
            let start = range.start;
            or_mapped_root_nulls(|index| Ok(start + index), output, is_null, checkpoint)
        }
        OccurrenceRows::Mapped { rows, ordinals } => or_mapped_root_nulls(
            |index| {
                rows.get(ordinals[index])
                    .copied()
                    .ok_or_else(|| invariant(ValueViolation::Bounds))
            },
            output,
            is_null,
            checkpoint,
        ),
    }
}
fn or_mapped_root_nulls(
    row_at: impl Fn(usize) -> ExecutionResult<usize>,
    output: &mut [bool],
    mut is_null: impl FnMut(usize) -> ExecutionResult<bool>,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    for (index, result) in output.iter_mut().enumerate() {
        if index.is_multiple_of(256) {
            checkpoint()?;
        }
        if !*result {
            *result = is_null(row_at(index)?)?;
        }
    }
    Ok(())
}
pub(crate) struct CanonicalTupleBatch<'a> {
    arrays: &'a [ArrayRef],
    storage: CanonicalTupleStorage,
}
impl CanonicalTupleBatch<'_> {
    pub(crate) fn into_storage(self) -> CanonicalTupleStorage {
        self.storage
    }
    pub(crate) fn string_component(
        &self,
        column: usize,
        row: usize,
    ) -> ExecutionResult<Option<Option<&str>>> {
        self.storage.view(self.arrays).string_component(column, row)
    }
    #[cfg(test)]
    pub(crate) fn encode_row(
        &self,
        row: usize,
        allocator: super::allocation::AggregateAllocator,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<super::allocation::AggregateVec<u8>> {
        self.storage
            .view(self.arrays)
            .encode_row(row, allocator, checkpoint)
    }
}
impl<'a> CanonicalTupleView<'a> {
    fn root_null_component(&self, column: usize) -> ExecutionResult<RootNullComponent<'a>> {
        let (array, row_map) = self.physical_component(column)?;
        let decoded = self
            .storage
            .bytes
            .get(column)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?
            .as_ref();
        Ok(RootNullComponent {
            array,
            len: array.len(),
            decoded,
            row_map,
        })
    }

    /// The source row/ordinal mapping is borrowed from the original captured
    /// input. Bind a component once, then observe its existing decoded or
    /// physical root NULL over the requested occurrence batch.
    pub(crate) fn component_range_root_nulls_observed(
        &self,
        components: Range<usize>,
        occurrences: OccurrenceRows<'_>,
        output: &mut [bool],
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        checkpoint()?;
        if components.start > components.end
            || components.end > self.arrays.len()
            || output.len() != occurrences.len()
        {
            return Err(invariant(ValueViolation::Bounds));
        }
        for (index, result) in output.iter_mut().enumerate() {
            if index.is_multiple_of(256) {
                checkpoint()?;
            }
            *result = false;
        }
        for column in components {
            checkpoint()?;
            let component = self.root_null_component(column)?;
            match component.decoded {
                Some(decoded) => or_component_root_nulls(
                    &occurrences,
                    output,
                    |row| {
                        decoded
                            .value(component.row(row)?)
                            .map_err(ExecutionFailure::from_domain)
                            .map(|value| value.is_none())
                    },
                    checkpoint,
                )?,
                None => or_component_root_nulls(
                    &occurrences,
                    output,
                    |row| {
                        Ok(normalized_root_is_null(
                            component.array.as_ref(),
                            component.row(row)?,
                        ))
                    },
                    checkpoint,
                )?,
            }
        }
        checkpoint()?;
        Ok(())
    }

    pub(crate) fn physical_component(
        &self,
        column: usize,
    ) -> ExecutionResult<(&'a ArrayRef, Option<&'a [usize]>)> {
        let array = self
            .arrays
            .get(column)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        Ok(
            match self.storage.normalized.get(column).and_then(Option::as_ref) {
                Some(normalized) => (&normalized.array, Some(&normalized.row_map)),
                None => (array, None),
            },
        )
    }

    /// Borrow an already decoded SQL STRING component for bounded diagnostics.
    /// The outer Option distinguishes non-STRING columns from logical NULL.
    pub(crate) fn string_component(
        &self,
        column: usize,
        row: usize,
    ) -> ExecutionResult<Option<Option<&'a str>>> {
        match self.storage.bytes.get(column) {
            Some(Some(decoded)) if decoded.is_utf8() => decoded
                .string(row)
                .map(Some)
                .map_err(ExecutionFailure::from_domain),
            Some(_) => Ok(None),
            None => Err(invariant(ValueViolation::Bounds)),
        }
    }

    #[cfg(test)]
    pub(crate) fn row_has_null(&self, row: usize) -> ExecutionResult<bool> {
        self.row_has_null_observed(row, &|| Ok(()))
    }

    pub(crate) fn row_has_null_observed(
        &self,
        row: usize,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<bool> {
        checkpoint()?;
        for column in 0..self.arrays.len() {
            if column.is_multiple_of(256) {
                checkpoint()?;
            }
            if self.root_null_component(column)?.is_null(row)? {
                return Ok(true);
            }
        }
        checkpoint()?;
        Ok(false)
    }

    #[cfg(test)]
    pub(crate) fn encode_row(
        &self,
        row: usize,
        allocator: super::allocation::AggregateAllocator,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<super::allocation::AggregateVec<u8>> {
        let mut key = super::allocation::AggregateVec::new_in(allocator.clone());
        for column in 0..self.arrays.len() {
            self.append_component(column, row, &mut key, &allocator, checkpoint)?;
        }
        Ok(key)
    }

    /// The same canonical author can encode one complex component. Local
    /// component hashing therefore never serializes neighboring STRING values
    /// or bypasses their V dictionary cache.
    pub(crate) fn encode_component_row(
        &self,
        column: usize,
        row: usize,
        allocator: super::allocation::AggregateAllocator,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<super::allocation::AggregateVec<u8>> {
        let mut key = super::allocation::AggregateVec::new_in(allocator.clone());
        self.append_component(column, row, &mut key, &allocator, checkpoint)?;
        Ok(key)
    }

    fn append_component(
        &self,
        column: usize,
        row: usize,
        key: &mut super::allocation::AggregateVec<u8>,
        allocator: &super::allocation::AggregateAllocator,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        let array = self
            .arrays
            .get(column)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        let decoded = self
            .storage
            .bytes
            .get(column)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        let normalized = self
            .storage
            .normalized
            .get(column)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        let (array, row) = if let Some(normalized) = normalized {
            (
                &normalized.array,
                *normalized
                    .row_map
                    .get(row)
                    .filter(|&&row| row != usize::MAX)
                    .ok_or_else(|| invariant(ValueViolation::Bounds))?,
            )
        } else {
            (array, row)
        };
        checkpoint()?;
        if let Some(decoded) = decoded {
            let value = decoded.value(row).map_err(ExecutionFailure::from_domain)?;
            let count = value.map_or(1, |bytes| 9usize.saturating_add(bytes.len()));
            key.try_reserve_exact(count).map_err(|source| {
                allocator.allocation_error("reserve canonical tuple bytes", source)
            })?;
            if let Some(bytes) = value {
                key.push(1);
                key.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                for part in bytes.chunks(64 * 1024) {
                    checkpoint()?;
                    key.extend_from_slice(part);
                }
            } else {
                key.push(0);
            }
        } else {
            super::key_builder::append_canonical_nullable_tracked_observed(
                array, row, key, checkpoint,
            )?;
        }
        Ok(())
    }
}

pub(crate) fn prepare_canonical_tuple<'a>(
    arrays: &'a [ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<CanonicalTupleBatch<'a>> {
    prepare_canonical_tuple_core(
        arrays,
        key_types,
        selected,
        conversions,
        owner,
        checkpoint,
        false,
    )
}

/// A local equality index explicitly projects same-domain byte leaves to its
/// own frozen layout. Versioned distribution callers retain the default path.
pub(crate) fn prepare_canonical_tuple_with_byte_layout_projection<'a>(
    arrays: &'a [ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<CanonicalTupleBatch<'a>> {
    prepare_canonical_tuple_core(
        arrays,
        key_types,
        selected,
        conversions,
        owner,
        checkpoint,
        true,
    )
}

/// Reads validity through the decoded mapping. It neither binds the byte
/// carrier nor reads a value, and a carrier without NULLs needs no traversal.
fn reject_required_nulls(
    array: &ArrayRef,
    decoded: Option<&DecodedBytes>,
    selected: &ReachableRows<'_>,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    let reject = |is_null: &dyn Fn(usize) -> ExecutionResult<bool>| {
        let mut visited = 0usize;
        selected
            .for_each(&mut |row| {
                if visited.is_multiple_of(256) {
                    checkpoint()?;
                }
                visited += 1;
                if is_null(row)? {
                    return Err(invariant(ValueViolation::RequiredNull));
                }
                Ok(())
            })
            .map_err(original_failure)
    };
    checkpoint()?;
    let Some(decoded) = decoded else {
        if array.null_count() == 0 && !matches!(array.data_type(), DataType::Null) {
            return Ok(());
        }
        return reject(&|row| Ok(normalized_root_is_null(array.as_ref(), row)));
    };
    let bottom = decoded.bottom();
    let mapping = decoded.mapping();
    if bottom.null_count() == 0
        && mapping
            .dictionary_keys()
            .is_none_or(|keys| keys.null_count() == 0)
    {
        return Ok(());
    }
    reject(&|row| {
        Ok(mapping
            .mapped_row(row)
            .map_err(ExecutionFailure::from_domain)?
            .is_none_or(|row| bottom.is_null(row)))
    })
}

fn prepare_canonical_tuple_core<'a>(
    arrays: &'a [ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    conversions: &mut ValueConversionContext,
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
    project_byte_layouts: bool,
) -> ExecutionResult<CanonicalTupleBatch<'a>> {
    if arrays.len() != key_types.len() || arrays.is_empty() {
        return Err(invariant(ValueViolation::Layout));
    }
    request::<Option<DecodedBytes>>(owner, arrays.len())?;
    let mut bytes = Vec::new();
    request::<Option<NormalizedNested>>(owner, arrays.len())?;
    let mut normalized = Vec::with_capacity(arrays.len());
    bytes.try_reserve_exact(arrays.len()).map_err(|source| {
        ExecutionFailure::from_domain(ValueError::Allocation {
            requested: arrays
                .len()
                .saturating_mul(size_of::<Option<DecodedBytes>>()),
            source,
        })
    })?;
    let storage = owner.storage_lifetime();
    for (array, ty) in arrays.iter().zip(key_types) {
        checkpoint()?;
        if array.len() != selected.len() {
            return Err(invariant(ValueViolation::Bounds));
        }
        let nested = if needs_nested_normalization(array, ty) {
            Some(normalize_nested_selected(
                array,
                ty,
                selected,
                conversions,
                owner,
                checkpoint,
                project_byte_layouts,
            )?)
        } else {
            None
        };
        let decoded = if let Some(layout) = ByteLayout::from_data_type(ty.data_type()) {
            let source = ByteSource::parse(array, layout, None)
                .map_err(ExecutionFailure::from_domain)?
                .with_storage(&storage);
            Some(
                conversions
                    .decode_structured_observed(
                        &source,
                        selected,
                        &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                        &mut |_| checkpoint(),
                        &mut |value| structure(owner, value),
                    )
                    .map_err(original_failure)?,
            )
        } else {
            if array.data_type() != ty.data_type() && nested.is_none() {
                return Err(invariant(ValueViolation::Layout));
            }
            None
        };
        // A nullable key accepts every selected value. Its consumer binds the
        // decoded bytes once, so no separate row traversal is needed here.
        if !ty.nullable() {
            reject_required_nulls(array, decoded.as_ref(), selected, checkpoint)?;
        }
        bytes.push(decoded);
        normalized.push(nested);
    }
    Ok(CanonicalTupleBatch {
        arrays,
        storage: CanonicalTupleStorage {
            bytes,
            normalized,
            _storage: storage,
        },
    })
}

/// Applicability is an explicit consumer policy. A matched target may never
/// acquire the NULL grouping identity, even if an outer join made it nullable.
pub(crate) fn require_non_null_keys(
    arrays: &[ArrayRef],
    key_types: &[FunctionValueType],
    selected: &ReachableRows<'_>,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    if arrays.len() != key_types.len() {
        return Err(invariant(ValueViolation::Layout));
    }
    for (array, ty) in arrays.iter().zip(key_types) {
        if array.len() != selected.len() {
            return Err(invariant(ValueViolation::Bounds));
        }
        let source = ByteLayout::from_data_type(ty.data_type())
            .map(|layout| ByteSource::parse(array, layout, None))
            .transpose()
            .map_err(ExecutionFailure::from_domain)?;
        selected
            .for_each(&mut |row| {
                checkpoint()?;
                let null = if let Some(source) = &source {
                    source
                        .value(row)
                        .map_err(ExecutionFailure::from_domain)?
                        .is_none()
                } else {
                    array.is_null(row)
                };
                if null {
                    Err(invariant(ValueViolation::RequiredNull))
                } else {
                    Ok(())
                }
            })
            .map_err(original_failure)?;
    }
    Ok(())
}

/// Pure fixture declarations retain the actual encoded field representation;
/// the logical value binding always comes from the explicit frozen types.
#[cfg(test)]
pub(crate) fn typed_encoded_tuple_fixture(
    names: &[&str],
    slots: &[novarocks_local_program::SlotId],
    types: &[FunctionValueType],
    columns: Vec<ArrayRef>,
    rows: usize,
) -> crate::exec::chunk::Chunk {
    use crate::exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema};
    use crate::runtime::runtime_state::RuntimeErrorState;
    use std::sync::Arc;
    assert_eq!(names.len(), types.len());
    assert_eq!(slots.len(), types.len());
    assert_eq!(columns.len(), types.len());
    let pure = ValueTypeStorageLifetime::pure();
    let declared = names
        .iter()
        .zip(slots)
        .zip(types)
        .zip(&columns)
        .map(|(((name, slot), ty), column)| {
            ChunkSlotSchema::try_new_typed(
                *slot,
                Arc::new(arrow::datatypes::Field::new(
                    *name,
                    column.data_type().clone(),
                    ty.nullable(),
                )),
                ty.typed_binding().clone(),
                None,
                pure.clone(),
            )
            .unwrap()
        })
        .collect();
    let schema = Arc::new(ChunkSchema::try_new_typed(declared, pure).unwrap());
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("encoded tuple fixture construction"),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let owner = factory.begin_typed_construction(&schema).unwrap();
    owner
        .observe(
            0,
            &[],
            crate::exec::chunk::ArrayNormalizationStep::CreateChunkColumns {
                channels: columns.len(),
            },
        )
        .unwrap();
    Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
        schema,
        columns,
        rows,
        owner.storage_lifetime(),
        |step| owner.observe(0, &[], step),
    )
    .unwrap()
}

#[cfg(test)]
pub(crate) fn variant_partition_fixture() -> (ArrayRef, FunctionValueType) {
    use arrow::array::LargeBinaryArray;
    use novarocks_scalar_types::ValueLogicalType;

    fn serialized(value: &[u8]) -> Vec<u8> {
        let mut framed = ((3 + value.len()) as u32).to_le_bytes().to_vec();
        framed.extend_from_slice(&[1, 0, 0]);
        framed.extend_from_slice(value);
        framed
    }
    let integer = serialized(&[3 << 2, 1]);
    let decimal = serialized(&[8 << 2, 1, 10, 0, 0, 0]);
    let mut nan = vec![7 << 2];
    nan.extend_from_slice(&f64::NAN.to_le_bytes());
    let nan = serialized(&nan);
    let null = serialized(&[0]);
    (
        std::sync::Arc::new(LargeBinaryArray::from(vec![
            Some(integer.as_slice()),
            Some(decimal.as_slice()),
            Some(nan.as_slice()),
            Some(nan.as_slice()),
            None,
            Some(null.as_slice()),
        ])),
        FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Variant,
        )
        .unwrap(),
    )
}

#[cfg(test)]
#[path = "partition_keys/tests.rs"]
pub(crate) mod colocation;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        DictionaryArray, Int32Builder, LargeStringArray, ListBuilder, StringArray, StringBuilder,
        StringViewArray, StructArray,
    };
    use arrow::datatypes::{Field, Int32Type};
    use novarocks_failure_types::FailureProjection;
    use novarocks_value_arrays::hash_eq::{NullEquality, equal_row_observed};
    use std::sync::Arc;

    fn owner() -> Box<dyn InputConstructionOwner> {
        let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            LayoutProbe::new("tuple construction"),
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        )
        .unwrap();
        let declaration = crate::exec::chunk::typed_fixture::layout(
            Arc::new(arrow::datatypes::Schema::empty()),
            &[],
            &[],
        );
        let schema = factory.create_compiled_chunk_schema(&declaration).unwrap();
        factory.begin_typed_construction(&schema).unwrap()
    }
    #[test]
    fn both_variant_placement_levels_share_exact_typed_keys() {
        use novarocks_scalar_types::PartitionHashDomain;

        let (array, ty) = variant_partition_fixture();
        let owner = owner();
        let batch = variant_tuple_hashes_observed(
            &[array],
            &[ty],
            &ReachableRows::all(6),
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        let hashes = batch.as_slice();
        for domain in [
            PartitionHashDomain::InstanceV1,
            PartitionHashDomain::DriverV1,
        ] {
            assert_eq!(
                domain.mix(hashes[0].unwrap()),
                domain.mix(hashes[1].unwrap())
            );
        }
        assert!(batch.is_matchable(0));
        assert!(batch.is_matchable(1));
        assert!(!batch.is_matchable(2));
        assert!(!batch.is_matchable(3));
        assert!(batch.is_matchable(4));
        assert!(batch.is_matchable(5));
        assert_ne!(hashes[4], hashes[5]);
    }

    pub(super) fn hashes(
        array: ArrayRef,
        ty: FunctionValueType,
        selected: &[usize],
    ) -> Vec<Option<u64>> {
        let len = array.len();
        let owner = owner();
        exchange_v1_hashes_observed(
            &[array],
            &[ty],
            &ReachableRows::indices(len, selected),
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap()
        .hashes
    }

    #[test]
    fn persisted_empty_key_and_typed_null_have_distinct_frozen_hashes() {
        let owner = owner();
        let mut conversions = ValueConversionContext::default();
        let empty = persistent_group_hashes_observed(
            PartitionHashAlgorithm::ExchangeV1,
            &[],
            &[],
            &ReachableRows::indices(2, &[0]),
            &mut conversions,
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        let null: ArrayRef = Arc::new(Int64Array::from(vec![None]));
        let typed = persistent_group_hashes_observed(
            PartitionHashAlgorithm::ExchangeV1,
            &[null],
            &[FunctionValueType::new(DataType::Int64, true)],
            &ReachableRows::all(1),
            &mut conversions,
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        assert_eq!(empty.as_slice(), &[Some(0xcbf2_9ce4_8422_2325), None]);
        assert_eq!(typed.as_slice(), &[Some(0x0631_2a7b_a276_24ce)]);
    }

    #[test]
    fn persisted_multi_key_hash_freezes_signed_zero_and_nan_identity() {
        let owner = owner();
        let floats = Float64Array::from(vec![
            0.0,
            -0.0,
            f64::from_bits(0x7ff8_0000_0000_0100),
            f64::from_bits(0xfff8_0000_0000_0001),
            0.0,
        ]);
        let integers = Int64Array::from(vec![21, 21, 21, 21, 22]);
        let arrays: [ArrayRef; 2] = [Arc::new(floats), Arc::new(integers)];
        let types = [
            FunctionValueType::new(DataType::Float64, false),
            FunctionValueType::new(DataType::Int64, false),
        ];
        let expected = [
            Some(0x1b56_0df4_06fc_5ef0),
            Some(0x1b56_0df4_06fc_5ef0),
            Some(0x2e6f_324b_d1b6_7293),
            Some(0x2e6f_324b_d1b6_7293),
            Some(0x5a09_70ad_2c5d_d827),
        ];
        let hash = |algorithm| {
            persistent_group_hashes_observed(
                algorithm,
                &arrays,
                &types,
                &ReachableRows::all(expected.len()),
                &mut ValueConversionContext::default(),
                owner.as_ref(),
                &|| Ok(()),
            )
        };
        let actual = hash(PartitionHashAlgorithm::ExchangeV1).unwrap();
        assert_eq!(actual.as_slice(), &expected);

        let error = hash(PartitionHashAlgorithm::ExchangeV2)
            .err()
            .expect("the scalar tuple does not admit V2");
        assert_eq!(
            error.failure_fact(),
            invariant(ValueViolation::Layout).failure_fact(),
        );
    }

    #[test]
    fn nested_keys_restore_exchange_nullable_flags_without_changing_identity() {
        use arrow::buffer::OffsetBuffer;

        let array = |field_name, nullable, values: ArrayRef| {
            let row: ArrayRef = Arc::new(StructArray::new(
                vec![Field::new(field_name, values.data_type().clone(), nullable)].into(),
                vec![values],
                None,
            ));
            Arc::new(ListArray::new(
                Arc::new(Field::new_list_field(row.data_type().clone(), nullable)),
                OffsetBuffer::new(vec![0, 1, 2].into()),
                row,
                None,
            )) as ArrayRef
        };
        let frozen = array("", false, Arc::new(StringArray::from(vec!["a", "b"])));
        let wire = array("", true, Arc::new(StringArray::from(vec!["a", "b"])));
        let ty = FunctionValueType::new(frozen.data_type().clone(), false);
        assert_eq!(
            hashes(Arc::clone(&frozen), ty.clone(), &[0, 1]),
            hashes(wire, ty.clone(), &[0, 1]),
        );

        let owner = owner();
        let types = [ty];
        let other_byte_layout = [array(
            "",
            true,
            Arc::new(LargeStringArray::from(vec!["a", "b"])),
        )];
        let tuples = prepare_canonical_tuple_with_byte_layout_projection(
            &other_byte_layout,
            &types,
            &ReachableRows::all(2),
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap()
        .into_storage();
        let (projected, _) = tuples
            .view(&other_byte_layout)
            .physical_component(0)
            .unwrap();
        assert_eq!(projected.to_data(), frozen.to_data());

        let prepare = |input: &ArrayRef, rows: &[usize]| {
            prepare_canonical_tuple(
                std::slice::from_ref(input),
                &types,
                &ReachableRows::indices(2, rows),
                &mut ValueConversionContext::default(),
                owner.as_ref(),
                &|| Ok(()),
            )
            .map(|_| ())
        };
        let invalid = array("", true, Arc::new(StringArray::from(vec![Some("a"), None])));
        prepare(&invalid, &[0]).unwrap();
        assert_eq!(
            prepare(&invalid, &[0, 1]).unwrap_err().failure_fact(),
            invariant(ValueViolation::RequiredNull).failure_fact(),
        );
        let wrong_name = array("changed", true, Arc::new(StringArray::from(vec!["a", "b"])));
        assert_eq!(
            prepare(&wrong_name, &[0, 1]).unwrap_err().failure_fact(),
            invariant(ValueViolation::Layout).failure_fact(),
        );
    }

    #[test]
    fn integer_and_list_policy_matches_frozen_independent_vectors() {
        let expected = vec![
            Some(0xba40_0326_6bee_b280),
            Some(0x8444_774a_16bf_1347),
            Some(0xbae5_6b09_101e_acff),
            Some(0xc37b_be04_8b3c_40b7),
        ];
        for array in [
            Arc::new(Int32Array::from(vec![7, 8, 0, -1])) as ArrayRef,
            Arc::new(Int64Array::from(vec![7, 8, 0, -1])) as ArrayRef,
        ] {
            let ty = FunctionValueType::new(array.data_type().clone(), false);
            assert_eq!(hashes(array, ty, &[0, 1, 2, 3]), expected);
        }
        let mut ints = ListBuilder::new(Int32Builder::new());
        ints.values().append_value(1);
        ints.values().append_null();
        ints.values().append_value(2);
        ints.append(true);
        let ints = Arc::new(ints.finish()) as ArrayRef;
        assert_eq!(
            hashes(
                ints.clone(),
                FunctionValueType::new(ints.data_type().clone(), false),
                &[0]
            ),
            vec![Some(0xeb8e_49fb_b320_0ba4)]
        );
        let mut strings = ListBuilder::new(StringBuilder::new());
        strings.values().append_value("alpha");
        strings.values().append_value("beta");
        strings.append(true);
        let strings = Arc::new(strings.finish()) as ArrayRef;
        assert_eq!(
            hashes(
                strings.clone(),
                FunctionValueType::new(strings.data_type().clone(), false),
                &[0]
            ),
            vec![Some(0x28fb_b7b3_98da_887e)]
        );
    }
    #[test]
    fn ordinary_v2_map_identity_keeps_a_mixed_tuple_together_and_v1_routes_stay_frozen() {
        let maps = super::super::key_builder::permuted_map_fixture();
        let arrays = [Arc::new(Int32Array::from(vec![1; 4])) as ArrayRef, maps];
        let types = [
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(arrays[1].data_type().clone(), true),
        ];
        let owner = owner();
        let selected = ReachableRows::all(4);
        let mut conversions = ValueConversionContext::default();
        let old = exchange_v1_hashes_observed(
            &arrays,
            &types,
            &selected,
            &mut conversions,
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        let new = exchange_v2_hashes_observed(
            &arrays,
            &types,
            &selected,
            &mut conversions,
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        // Derived independently from the framed entry bytes, two FNV
        // combination steps, and the widened companion integer.
        assert_eq!(
            old.as_slice(),
            &[
                Some(0xa08b_6028_bcbe_1d06),
                Some(0x02ba_b0f8_4c58_5bb2),
                Some(0x626f_daf6_d7ea_bdd8),
                Some(0xadc7_3216_f839_4b27),
            ]
        );
        assert_eq!(
            new.as_slice(),
            &[
                Some(0x02ba_b0f8_4c58_5bb2),
                Some(0x02ba_b0f8_4c58_5bb2),
                Some(0x626f_daf6_d7ea_bdd8),
                Some(0xadc7_3216_f839_4b27),
            ]
        );
        for count in [3, 8] {
            assert_ne!(
                old.as_slice()[0].unwrap() % count,
                old.as_slice()[1].unwrap() % count
            );
            assert_eq!(
                new.as_slice()[0].unwrap() % count,
                new.as_slice()[1].unwrap() % count
            );
        }
        let selected = ReachableRows::indices(4, &[1, 3]);
        let sparse = exchange_v2_hashes_observed(
            &arrays,
            &types,
            &selected,
            &mut conversions,
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        assert_eq!(
            sparse.as_slice(),
            &[None, new.as_slice()[1], None, new.as_slice()[3]]
        );
    }

    #[test]
    fn public_byte_equality_hash_and_tuple_identity_agree_across_carriers() {
        let values = vec![Some("alpha"), None, Some("beta")];
        let plain = Arc::new(StringArray::from(values.clone())) as ArrayRef;
        let carriers = vec![
            (plain.clone(), ByteLayout::Utf8),
            (
                Arc::new(LargeStringArray::from(values.clone())) as ArrayRef,
                ByteLayout::LargeUtf8,
            ),
            (
                Arc::new(StringViewArray::from(values)) as ArrayRef,
                ByteLayout::Utf8View,
            ),
            (
                Arc::new(
                    DictionaryArray::<Int32Type>::try_new(
                        Int32Array::from(vec![Some(0), None, Some(1)]),
                        Arc::new(StringArray::from(vec!["alpha", "beta"])) as ArrayRef,
                    )
                    .unwrap(),
                ) as ArrayRef,
                ByteLayout::Utf8,
            ),
        ];
        let owner = owner();
        let state_owner = LayoutProbe::new("tuple identity bytes");
        let allocator = super::super::allocation::AggregateAllocator::new(state_owner.clone());
        let mut context = ValueConversionContext::default();
        let expected = hashes(
            plain.clone(),
            FunctionValueType::new(DataType::Utf8, true),
            &[0, 1, 2],
        );
        let base_source = ByteSource::parse(&plain, ByteLayout::Utf8, None).unwrap();
        let decoded_base = context
            .decode_structured_observed(
                &base_source,
                &ReachableRows::all(3),
                &mut |_| Ok::<_, ExecutionFailure>(()),
                &mut |_| Ok(()),
                &mut |_| Ok(()),
            )
            .unwrap();
        let mut reference = None;
        for (array, layout) in carriers {
            let source = ByteSource::parse(&array, layout, None).unwrap();
            let decoded = context
                .decode_structured_observed(
                    &source,
                    &ReachableRows::all(3),
                    &mut |_| Ok::<_, ExecutionFailure>(()),
                    &mut |_| Ok(()),
                    &mut |_| Ok(()),
                )
                .unwrap();
            for row in 0..3 {
                assert_eq!(
                    equal_row_observed(
                        &decoded_base,
                        row,
                        &decoded,
                        row,
                        NullEquality::Equal,
                        &mut |_| Ok::<_, ExecutionFailure>(())
                    )
                    .unwrap(),
                    Some(true)
                );
            }
            let ty = FunctionValueType::new(layout.data_type(), true);
            assert_eq!(hashes(array.clone(), ty.clone(), &[0, 1, 2]), expected);
            let arrays = [array];
            let tuples = prepare_canonical_tuple(
                &arrays,
                &[ty],
                &ReachableRows::all(3),
                &mut context,
                owner.as_ref(),
                &|| Ok(()),
            )
            .unwrap();
            let key = tuples.encode_row(0, allocator.clone(), &|| Ok(())).unwrap();
            if let Some(reference) = &reference {
                assert_eq!(key.as_slice(), reference);
            } else {
                reference = Some(key.to_vec());
            }
        }
        assert_eq!(state_owner.current(), 0);
    }
    #[test]
    fn excluded_required_dictionary_value_is_never_read_and_selected_null_refuses() {
        let array = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0, 1]),
                Arc::new(StringArray::from(vec![Some("reachable"), None])) as ArrayRef,
            )
            .unwrap(),
        ) as ArrayRef;
        let ty = FunctionValueType::new(DataType::Utf8, false);
        let selected = hashes(array.clone(), ty.clone(), &[0]);
        assert!(selected[0].is_some());
        assert_eq!(selected[1], None);
        let owner = owner();
        let error = exchange_v1_hashes_observed(
            std::slice::from_ref(&array),
            std::slice::from_ref(&ty),
            &ReachableRows::all(2),
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| Ok(()),
        )
        .err()
        .unwrap();
        assert_eq!(
            error.failure_fact().class(),
            novarocks_failure_types::FailureClass::Invariant
        );
        assert!(
            require_non_null_keys(
                &[array],
                &[ty],
                &ReachableRows::indices(2, &[0]),
                &|| Ok(())
            )
            .is_ok()
        );
    }
    #[test]
    fn nested_dictionary_is_materialized_only_after_selected_batch_projection() {
        let dictionary = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0, 1]),
                Arc::new(StringArray::from(vec![Some("reachable"), None])) as ArrayRef,
            )
            .unwrap(),
        ) as ArrayRef;
        let actual_field = Arc::new(Field::new("value", dictionary.data_type().clone(), false));
        // Arrow's convenience StructArray constructor rejects logical NULL
        // behind a non-null dictionary key. Its safe ArrayData author admits
        // this physically valid carrier, as required_dictionary_nulls does.
        let data = arrow::array::ArrayData::builder(DataType::Struct(vec![actual_field].into()))
            .len(dictionary.len())
            .child_data(vec![dictionary.to_data()])
            .build()
            .unwrap();
        data.validate_full().unwrap();
        let array = Arc::new(StructArray::from(data)) as ArrayRef;
        let frozen =
            DataType::Struct(vec![Arc::new(Field::new("value", DataType::Utf8, false))].into());
        let ty = FunctionValueType::new(frozen, false);
        let result = hashes(array, ty, &[0]);
        assert!(result[0].is_some());
        assert_eq!(result[1], None);
    }
    #[test]
    fn original_control_failure_survives_the_adapter_boundary() {
        let owner = owner();
        let original = ExecutionFailure::from(novarocks_functions::KernelFailure::Operational(
            novarocks_functions::KernelDiagnostic::new("tuple control origin"),
        ));
        let error = exchange_v1_hashes_observed(
            &[Arc::new(Int32Array::from(vec![7]))],
            &[FunctionValueType::new(DataType::Int32, false)],
            &ReachableRows::all(1),
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| Err(original.clone()),
        )
        .err()
        .unwrap();
        assert_eq!(error, original);
    }
    #[test]
    fn hash_preparation_keeps_original_source_funding_until_operation_ends() {
        use arrow::{datatypes::Schema, record_batch::RecordBatch};
        use novarocks_local_program::SlotId;
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)]));
        let mut source = crate::exec::chunk::typed_fixture::chunk(
            RecordBatch::try_new(
                schema,
                vec![Arc::new(StringArray::from(vec!["alpha", "beta"])) as ArrayRef],
            )
            .unwrap(),
            &[SlotId::new(1)],
            &[FunctionValueType::new(DataType::Utf8, false)],
        );
        let funding = LayoutProbe::new("original tuple source funding");
        source.attach_test_source(&funding);
        let original_bytes = funding.current();
        assert!(original_bytes > 0);
        let mut context = ValueConversionContext::default();
        let hashes = {
            let original = owner();
            let owner = source_key_owner(&source, original.as_ref()).unwrap();
            let dictionary = Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0, 1]),
                    source.columns()[0].clone(),
                )
                .unwrap(),
            ) as ArrayRef;
            exchange_v1_hashes_observed(
                &[dictionary],
                &[FunctionValueType::new(DataType::Utf8, false)],
                &ReachableRows::all(2),
                &mut context,
                owner.as_ref(),
                &|| Ok(()),
            )
            .unwrap()
        };
        drop(source);
        assert_eq!(funding.current(), original_bytes);
        drop(hashes);
        assert_eq!(
            funding.current(),
            original_bytes,
            "the active operation still owns decoded aliases and original finite funding"
        );
        drop(context);
        assert_eq!(funding.current(), 0);
    }
    #[test]
    fn sparse_excluded_prefix_observes_stop_without_reading_required_null_keys() {
        use std::cell::Cell;
        let owner = owner();
        let original = ExecutionFailure::from(novarocks_functions::KernelFailure::Operational(
            novarocks_functions::KernelDiagnostic::new("sparse excluded prefix stop"),
        ));
        let mut values = vec![None; 4096];
        values[4095] = Some(7);
        let numeric = Arc::new(Int32Array::from(values)) as ArrayRef;
        let selected = ReachableRows::indices(4096, &[4095]);
        let mut hashes = vec![None; 4096];
        hashes[4095] = Some(FNV_SEED);
        let calls = Cell::new(0usize);
        let error = append_column::<false>(
            &numeric,
            &FunctionValueType::new(DataType::Int32, false),
            &selected,
            &mut hashes,
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| {
                calls.set(calls.get() + 1);
                if calls.get() == 3 {
                    Err(original.clone())
                } else {
                    Ok(())
                }
            },
        )
        .unwrap_err();
        assert_eq!(calls.get(), 3);
        assert!(error.same_occurrence(&original));
        assert_eq!(hashes[4095], Some(FNV_SEED));
        assert!(hashes[..4095].iter().all(Option::is_none));
        append_column::<false>(
            &numeric,
            &FunctionValueType::new(DataType::Int32, false),
            &selected,
            &mut hashes,
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        assert_ne!(hashes[4095], Some(FNV_SEED));
        assert!(hashes[..4095].iter().all(Option::is_none));
        hashes[4095] = Some(FNV_SEED);

        let mut builder = ListBuilder::new(Int32Builder::new());
        for _ in 0..4095 {
            builder.append(false);
        }
        builder.values().append_value(7);
        builder.append(true);
        let list = Arc::new(builder.finish()) as ArrayRef;
        calls.set(0);
        let error = hash_list(
            &list,
            &selected,
            &mut hashes,
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| {
                calls.set(calls.get() + 1);
                if calls.get() == 2 {
                    Err(original.clone())
                } else {
                    Ok(())
                }
            },
        )
        .unwrap_err();
        assert!(error.same_occurrence(&original));
        assert_eq!(hashes[4095], Some(FNV_SEED));
        assert!(hashes[..4095].iter().all(Option::is_none));
    }

    #[test]
    fn actual_typed_nested_tuple_hash_and_state_encoding_observe_the_original_stop() {
        use arrow::array::{Int64Builder, ListBuilder};
        use std::cell::Cell;
        let mut nested = ListBuilder::new(Int64Builder::new());
        for value in 0..4096 {
            nested.values().append_value(value);
        }
        nested.append(true);
        let array = std::sync::Arc::new(nested.finish()) as ArrayRef;
        let ty = FunctionValueType::new(array.data_type().clone(), false);
        let arrays = [array];
        let types = [ty];
        let owner = owner();
        let original = ExecutionFailure::from(novarocks_functions::KernelFailure::Operational(
            novarocks_functions::KernelDiagnostic::new("actual typed nested tuple stop"),
        ));
        let calls = Cell::new(0usize);
        let failure = exchange_v1_hashes_observed(
            &arrays,
            &types,
            &ReachableRows::all(1),
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| {
                calls.set(calls.get() + 1);
                if calls.get() == 6 {
                    Err(original.clone())
                } else {
                    Ok(())
                }
            },
        )
        .err()
        .unwrap();
        assert_eq!(failure, original);
        let tuples = prepare_canonical_tuple(
            &arrays,
            &types,
            &ReachableRows::all(1),
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        let allocator = super::super::allocation::AggregateAllocator::new(LayoutProbe::new(
            "actual nested tuple encoding stop",
        ));
        calls.set(0);
        let failure = tuples
            .encode_row(0, allocator, &|| {
                calls.set(calls.get() + 1);
                if calls.get() == 4 {
                    Err(original.clone())
                } else {
                    Ok(())
                }
            })
            .unwrap_err();
        assert_eq!(failure, original);
    }
}
