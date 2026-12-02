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

//! View backing shared by the columns of one materialized relational state.
use std::alloc::Layout;

use arrow::{
    array::{ArrayData, ArrayRef, make_array},
    buffer::Buffer,
    datatypes::DataType,
};
use novarocks_functions::{KernelEvaluationControl, MAX_UNOBSERVED_KERNEL_WORK};
use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
use novarocks_value_arrays::{
    ValueError, ValueFailure,
    compact::{
        CompactViewLeaves, RetainedViewGeometry, ViewBackingRetention, is_string_dictionary,
    },
    storage::OwnerFacts,
};

use crate::{
    exec::{
        chunk::{ArrayNormalizationStep, Chunk, selected_window::SelectedWindow},
        pipeline::operator::{
            ConstructionFailure, InputConstructionFactory, InputConstructionOwner,
        },
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};

#[derive(Clone, Copy)]
pub(super) enum Retention {
    Growing,
    Complete,
}

fn retention(geometry: RetainedViewGeometry, mode: Retention) -> ViewBackingRetention {
    if matches!(mode, Retention::Complete)
        && geometry.referenced_bytes > 0
        && geometry
            .backing_capacity
            .is_some_and(|capacity| capacity <= geometry.referenced_bytes.saturating_mul(2))
    {
        ViewBackingRetention::BorrowUsed
    } else {
        ViewBackingRetention::CopyReferenced
    }
}

pub(super) fn contains_views(ty: &DataType) -> bool {
    contains(ty, is_view)
}

pub(super) fn contains_retained_bytes(ty: &DataType) -> bool {
    contains(ty, is_retained_leaf)
}

fn contains(ty: &DataType, leaf: fn(&DataType) -> bool) -> bool {
    if leaf(ty) {
        return true;
    }
    match ty {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => contains(field.data_type(), leaf),
        DataType::Struct(fields) => fields.iter().any(|field| contains(field.data_type(), leaf)),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| contains(field.data_type(), leaf)),
        DataType::Dictionary(_, value) => contains(value, leaf),
        _ => false,
    }
}

fn is_retained_leaf(ty: &DataType) -> bool {
    is_view(ty) || is_string_dictionary(ty)
}

fn is_view(ty: &DataType) -> bool {
    matches!(ty, DataType::Utf8View | DataType::BinaryView)
}

fn layout<T>(len: usize) -> ExecutionResult<Layout> {
    Layout::array::<T>(len)
        .map_err(|_| ConstructionFailure::from(LayoutResourceError::Arithmetic).into())
}

fn vector<T>(owner: &dyn InputConstructionOwner, len: usize) -> ExecutionResult<Vec<T>> {
    let request = layout::<T>(len)?;
    if request.size() != 0 {
        owner.request(request)?;
    }
    let mut output = Vec::new();
    output.try_reserve_exact(len).map_err(|source| {
        ExecutionFailure::from_domain(ValueError::Allocation {
            requested: request.size(),
            source,
        })
    })?;
    Ok(output)
}

fn source_value_error(cause: ValueFailure<ExecutionFailure>) -> ExecutionFailure {
    match cause {
        ValueFailure::Caller(cause) => cause,
        ValueFailure::Value(cause) => ExecutionFailure::from_domain(cause),
    }
}

fn count(data: &ArrayData, control: &dyn KernelEvaluationControl) -> ExecutionResult<usize> {
    control.checkpoint(1)?;
    if is_retained_leaf(data.data_type()) {
        return Ok(1);
    }
    let mut leaves = 0usize;
    for child in data.child_data() {
        leaves = leaves
            .checked_add(count(child, control)?)
            .ok_or_else(|| ConstructionFailure::from(LayoutResourceError::Arithmetic))?;
    }
    Ok(leaves)
}

fn collect(
    data: &ArrayData,
    leaves: &mut Vec<ArrayRef>,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<()> {
    control.checkpoint(1)?;
    if is_retained_leaf(data.data_type()) {
        leaves.push(make_array(data.clone()));
    } else {
        for child in data.child_data() {
            collect(child, leaves, control)?;
        }
    }
    Ok(())
}

fn rebuild(
    data: ArrayData,
    replacements: &mut impl Iterator<Item = ArrayRef>,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<ArrayData> {
    control.checkpoint(1)?;
    if is_retained_leaf(data.data_type()) {
        return Ok(replacements
            .next()
            .ok_or_else(|| {
                ConstructionFailure::InvalidSource(
                    "retained view is missing its replacement".into(),
                )
            })?
            .to_data());
    }
    if !contains_retained_bytes(data.data_type()) {
        return Ok(data);
    }
    let mut children = vector(owner, data.child_data().len())?;
    for child in data.child_data() {
        children.push(rebuild(child.clone(), replacements, owner, control)?);
    }
    data.into_builder()
        .child_data(children)
        .build()
        .map_err(|source| {
            novarocks_functions::control_values::AssemblyFailure::arrow(
                "retained view rebuild",
                source,
            )
            .into_kernel()
            .into()
        })
}

/// The columns already represent the selected domain. Callers keep the
/// original arrays and charges live while building the complete replacement.
/// Ownership of the dense non-view buffers remains with their actual author.
pub(super) fn compact_selected_views(
    columns: &mut [ArrayRef],
    mode: Retention,
    owner_facts: impl FnMut(&Buffer) -> OwnerFacts,
    owner: &dyn InputConstructionOwner,
    scratch: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Option<RetainedViewGeometry>> {
    match compact_selected_views_impl(columns, mode, None, owner_facts, owner, scratch, control)? {
        BoundedCompaction::Ready(geometry) => Ok(geometry),
        BoundedCompaction::TooLarge => unreachable!("unbounded retained view compaction"),
    }
}

pub(super) enum BoundedCompaction {
    Ready(Option<RetainedViewGeometry>),
    TooLarge,
}

/// Refuse an unpublished candidate row window if its planned copied bodies
/// alone exceed the original input capacity. This says nothing about the
/// final structures and is separate from actual construction or control errors.
pub(super) fn compact_selected_views_bounded(
    columns: &mut [ArrayRef],
    max_copied_body_bytes: usize,
    owner_facts: impl FnMut(&Buffer) -> OwnerFacts,
    owner: &dyn InputConstructionOwner,
    scratch: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<BoundedCompaction> {
    compact_selected_views_impl(
        columns,
        Retention::Growing,
        Some(max_copied_body_bytes),
        owner_facts,
        owner,
        scratch,
        control,
    )
}

fn compact_selected_views_impl(
    columns: &mut [ArrayRef],
    mode: Retention,
    max_copied_body_bytes: Option<usize>,
    owner_facts: impl FnMut(&Buffer) -> OwnerFacts,
    owner: &dyn InputConstructionOwner,
    scratch: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<BoundedCompaction> {
    enum Tree {
        Leaf,
        Nested(ArrayData),
        Unchanged,
    }

    let observe_metadata = |array: &ArrayRef| -> ExecutionResult<()> {
        let bytes =
            novarocks_functions::source_metadata_bytes_observed(array.as_ref(), &mut |_| {
                control.checkpoint(1).map_err(ExecutionFailure::from)
            })?;
        owner.observe_opaque_upper_bound(bytes)?;
        Ok(())
    };
    let mut trees = vector(scratch, columns.len())?;
    let mut leaves_count = 0usize;
    for (ordinal, column) in columns.iter().enumerate() {
        control.checkpoint(1)?;
        let (tree, leaves) = if is_retained_leaf(column.data_type()) {
            (Tree::Leaf, 1)
        } else if contains_retained_bytes(column.data_type()) {
            let dense = SelectedWindow {
                retained: owner,
                scratch,
                control,
                column: ordinal,
                copy_view_backing: false,
            }
            .project_column(column, column.data_type())?;
            // ArrayData projections and reboxing may coexist with the dense
            // arrays. Admit the author's whole-graph structural invoice.
            observe_metadata(&dense)?;
            let tree = dense.to_data();
            let leaves = count(&tree, control)?;
            (Tree::Nested(tree), leaves)
        } else {
            (Tree::Unchanged, 0)
        };
        leaves_count = leaves_count
            .checked_add(leaves)
            .ok_or_else(|| ConstructionFailure::from(LayoutResourceError::Arithmetic))?;
        trees.push(tree);
    }
    if leaves_count == 0 {
        return Ok(BoundedCompaction::Ready(None));
    }
    let mut leaves = vector(scratch, leaves_count)?;
    for (source, tree) in columns.iter().zip(&trees) {
        match tree {
            // Borrow the actual table here so multiple aliases contribute
            // their shared descriptor/bitmap/table allocations only once.
            Tree::Leaf => leaves.push(source.clone()),
            Tree::Nested(tree) => collect(tree, &mut leaves, control)?,
            Tree::Unchanged => {}
        }
    }
    let mut work = |units: usize| -> ExecutionResult<()> {
        // The original view plan reports rows and copied bytes. Forward its
        // actual work to both hosts without converting it to metadata quota.
        let quantum = MAX_UNOBSERVED_KERNEL_WORK as usize;
        if units == 0 {
            control.checkpoint(0)?;
        }
        for start in (0..units).step_by(quantum) {
            control.checkpoint((units - start).min(quantum) as u32)?;
        }
        scratch.observe(0, &[], ArrayNormalizationStep::ValueWork { units })?;
        Ok(())
    };
    let plan = CompactViewLeaves::plan_observed(
        &leaves,
        owner_facts,
        &mut |layout| scratch.request(layout).map_err(ExecutionFailure::from),
        &mut work,
    )
    .map_err(source_value_error)?;
    let geometry = plan.geometry();
    if max_copied_body_bytes.is_some_and(|limit| plan.copied_body_bytes() > limit as u128) {
        return Ok(BoundedCompaction::TooLarge);
    }
    for (column, tree) in columns.iter().zip(&trees) {
        if matches!(tree, Tree::Leaf) {
            observe_metadata(column)?;
        }
    }
    let compact = plan
        .execute_observed(
            retention(geometry, mode),
            &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
            &mut work,
        )
        .map_err(source_value_error)?;
    let mut leaves = compact.into_iter();
    let mut replacement = vector(scratch, columns.len())?;
    for tree in trees {
        replacement.push(match tree {
            Tree::Leaf => Some(leaves.next().ok_or_else(|| {
                ConstructionFailure::InvalidSource(
                    "retained view is missing its replacement".into(),
                )
            })?),
            Tree::Nested(tree) => Some(make_array(rebuild(tree, &mut leaves, owner, control)?)),
            Tree::Unchanged => None,
        });
    }
    if leaves.next().is_some() {
        return Err(ConstructionFailure::InvalidSource(
            "retained view has excess replacement leaves".into(),
        )
        .into());
    }
    control.checkpoint(0)?;
    for (column, replacement) in columns.iter_mut().zip(replacement) {
        if let Some(replacement) = replacement {
            *column = replacement;
        }
    }
    Ok(BoundedCompaction::Ready(Some(geometry)))
}

/// Append/capture has already selected its real columns and rows. Reuse the
/// original schema, and carry the source's finite custody only when some
/// original leaf or container backing actually survives the copy.
pub(super) fn compact_growing_chunk(
    source: Chunk,
    factory: Option<&dyn InputConstructionFactory>,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    if !source
        .columns()
        .iter()
        .any(|column| contains_retained_bytes(column.data_type()))
    {
        return Ok(source);
    }
    let factory = factory.ok_or(ConstructionFailure::MissingOwner)?;
    let schema = source.chunk_schema_ref();
    let owner = factory.begin_typed_construction(&schema)?;
    let scratch = factory.begin_typed_construction(&schema)?;
    compact_growing_chunk_with_owners(source, owner.as_ref(), scratch.as_ref(), control)
}

pub(super) fn compact_growing_chunk_with_owners(
    source: Chunk,
    owner: &dyn InputConstructionOwner,
    scratch: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    let mut columns = vector(owner, source.columns().len())?;
    columns.extend(source.columns().iter().cloned());
    if compact_selected_views(
        &mut columns,
        Retention::Growing,
        |_| OwnerFacts::default(),
        owner,
        scratch,
        control,
    )?
    .is_none()
    {
        return Ok(source);
    }
    let storage = if source
        .columns()
        .iter()
        .all(|column| is_retained_leaf(column.data_type()))
    {
        owner.storage_lifetime()
    } else {
        // The structural pass can borrow ordinary children and an unchanged
        // sibling can still hold its input backing.
        source.source_storage_lifetime_observed::<ConstructionFailure>(
            owner.storage_lifetime(),
            |layout| owner.request(layout),
        )?
    };
    let mut compacted = Chunk::try_new_typed_with_columns_owned_observed(
        source.chunk_schema_ref(),
        columns,
        source.len(),
        storage,
        |step| owner.observe(0, &[], step).map_err(ExecutionFailure::from),
    )?;
    if let Some(shard) = source.position_shard_source() {
        compacted.set_position_shard_source(shard.clone());
    }
    Ok(compacted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{StringViewArray, StringViewBuilder};
    use std::sync::Arc;

    #[test]
    fn joint_retention_discards_list_values_below_inactive_struct_rows() {
        use arrow::{
            array::{Array, ListArray, StructArray},
            buffer::{NullBuffer, OffsetBuffer},
            datatypes::Field,
        };
        let hidden = "hidden".repeat(16 * 1024);
        let reachable = "reachable".repeat(128);
        let values = Arc::new(StringViewArray::from(vec![
            reachable.as_str(),
            hidden.as_str(),
        ]));
        let list = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(DataType::Utf8View, true)),
            OffsetBuffer::new(vec![0_i32, 1, 2].into()),
            values,
            None,
        ));
        let nested = Arc::new(StructArray::new(
            vec![Field::new("list", list.data_type().clone(), true)].into(),
            vec![list],
            Some(NullBuffer::from(vec![true, false])),
        )) as ArrayRef;
        let mut columns = vec![nested; 4];
        let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
        let schema = crate::exec::chunk::ChunkSchema::try_new_typed(
            Vec::new(),
            novarocks_type_contract::ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let owner = factory.begin_typed_construction(&schema).unwrap();
        let scratch = factory.begin_typed_construction(&schema).unwrap();
        let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        );
        let geometry = compact_selected_views(
            &mut columns,
            Retention::Growing,
            |_| OwnerFacts::default(),
            owner.as_ref(),
            scratch.as_ref(),
            &control,
        )
        .unwrap()
        .unwrap();
        assert_eq!(geometry.referenced_bytes, reachable.len() as u128);
        let bodies = columns
            .iter()
            .map(|column| {
                let row = column.as_any().downcast_ref::<StructArray>().unwrap();
                assert!(row.is_null(1));
                let list = row.column(0).as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(list.value_offsets(), &[0, 1, 1]);
                let values = list
                    .values()
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                assert_eq!(values.len(), 1);
                assert_eq!(values.value(0), reachable);
                values.data_buffers()[0].data_ptr()
            })
            .collect::<Vec<_>>();
        assert!(bodies.iter().all(|body| *body == bodies[0]));
    }

    #[test]
    fn finite_owner_geometry_controls_joint_retention() {
        let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
        let schema = crate::exec::chunk::ChunkSchema::try_new_typed(
            Vec::new(),
            novarocks_type_contract::ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct ObservedWork(AtomicUsize);
        impl KernelEvaluationControl for ObservedWork {
            fn checkpoint(&self, units: u32) -> Result<(), novarocks_functions::KernelFailure> {
                assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
                self.0.fetch_add(units as usize, Ordering::Relaxed);
                Ok(())
            }
            fn wait(
                &self,
                _: std::time::Duration,
            ) -> Result<(), novarocks_functions::KernelFailure> {
                panic!("retained view construction cannot wait");
            }
        }
        let control = ObservedWork(AtomicUsize::new(0));
        for (capacity, mode, borrows) in [
            (2048, Retention::Complete, true),
            (2049, Retention::Complete, false),
            (2048, Retention::Growing, false),
        ] {
            control.0.store(0, Ordering::Relaxed);
            // The fixture owns the original Vec and reports its true capacity.
            let original = vec![b'a'; capacity];
            let allocation_capacity = original.capacity();
            let buffer = Buffer::from_vec(original);
            let pointer = buffer.data_ptr();
            let mut builder = StringViewBuilder::new();
            let index = builder.append_block(buffer);
            builder.try_append_view(index, 0, 1024).unwrap();
            let source = Arc::new(builder.finish());
            let structure_bytes = source.views().inner().capacity()
                + novarocks_type_contract::owned_resources::layout::arc_layout(
                    Layout::array::<Buffer>(source.data_buffers().len()).unwrap(),
                )
                .unwrap()
                .size();
            let mut columns = vec![source as ArrayRef; 4];
            let owner = factory.begin_typed_construction(&schema).unwrap();
            let scratch = factory.begin_typed_construction(&schema).unwrap();
            let geometry = compact_selected_views(
                &mut columns,
                mode,
                |region| OwnerFacts {
                    source: Some("fixture"),
                    full_capacity: Some(if region.data_ptr() == pointer {
                        allocation_capacity
                    } else {
                        region.capacity()
                    }),
                },
                owner.as_ref(),
                scratch.as_ref(),
                &control,
            )
            .unwrap()
            .unwrap();
            assert_eq!(geometry.backing_capacity, Some(capacity as u128));
            assert_eq!(geometry.referenced_bytes, 1024);
            assert_eq!(control.0.load(Ordering::Relaxed) >= 1024, !borrows);
            assert_eq!(
                geometry.view_structure_capacity,
                Some(structure_bytes as u128)
            );
            let views = columns
                .iter()
                .map(|column| column.as_any().downcast_ref::<StringViewArray>().unwrap())
                .collect::<Vec<_>>();
            let body = &views[0].data_buffers()[0];
            assert_eq!(body.data_ptr() == pointer, borrows);
            assert_eq!(body.len(), if borrows { capacity } else { 1024 });
            assert!(
                views
                    .iter()
                    .all(|view| view.data_buffers()[0].data_ptr() == body.data_ptr())
            );
        }
    }

    #[test]
    fn mixed_dictionary_and_view_geometry_unions_selected_ranges() {
        use arrow::{
            array::{DictionaryArray, Int32Array, StringArray},
            buffer::OffsetBuffer,
            datatypes::Int32Type,
        };

        let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
        let schema = crate::exec::chunk::ChunkSchema::try_new_typed(
            Vec::new(),
            novarocks_type_contract::ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        );
        for (capacity, reported, mode, borrowed) in [
            (2048, true, Retention::Complete, true),
            (2049, true, Retention::Complete, false),
            (2048, false, Retention::Complete, false),
            (2048, true, Retention::Growing, false),
        ] {
            let buffer = Buffer::from_vec(vec![b'a'; capacity]);
            let address = buffer.data_ptr();
            let values: ArrayRef = Arc::new(StringArray::new(
                OffsetBuffer::new(vec![0, 1024, capacity as i32].into()),
                buffer.clone(),
                None,
            ));
            let old_bottom = Arc::downgrade(&values);
            let dictionary = Arc::new(DictionaryArray::<Int32Type>::new(
                Int32Array::from(vec![Some(0), None, Some(0)]),
                values.clone(),
            )) as ArrayRef;
            let mut view = StringViewBuilder::new();
            let region = view.append_block(buffer);
            view.try_append_view(region, 512, 512).unwrap();
            view.append_null();
            view.try_append_view(region, 768, 256).unwrap();
            let mut columns = vec![dictionary.clone(), dictionary, Arc::new(view.finish())];
            let owner = factory.begin_typed_construction(&schema).unwrap();
            let scratch = factory.begin_typed_construction(&schema).unwrap();
            let geometry = compact_selected_views(
                &mut columns,
                mode,
                |region| OwnerFacts {
                    source: Some("fixture"),
                    full_capacity: (reported || region.data_ptr() != address)
                        .then(|| region.capacity()),
                },
                owner.as_ref(),
                scratch.as_ref(),
                &control,
            )
            .unwrap()
            .unwrap();
            assert_eq!(geometry.referenced_bytes, 1024);
            assert_eq!(
                geometry.backing_capacity,
                reported.then_some(capacity as u128)
            );
            drop(values);
            assert_eq!(old_bottom.strong_count() > 0, borrowed);
            let dictionary = |ordinal: usize| {
                columns[ordinal]
                    .as_any()
                    .downcast_ref::<DictionaryArray<Int32Type>>()
                    .unwrap()
            };
            assert!(Arc::ptr_eq(dictionary(0).values(), dictionary(1).values()));
            assert_eq!(
                dictionary(0).keys_iter().collect::<Vec<_>>(),
                [Some(0), None, Some(0)]
            );
            assert_eq!(dictionary(0).values().len(), if borrowed { 2 } else { 1 });
            let view = columns[2]
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(view.value(0), "a".repeat(512));
            assert_eq!(view.data_buffers()[0].data_ptr() == address, borrowed);
            assert_eq!(
                view.data_buffers()[0].data_ptr(),
                dictionary(0)
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .values()
                    .data_ptr(),
            );
        }
    }

    #[test]
    fn retained_dictionary_with_only_null_keys_releases_its_entire_bottom() {
        use arrow::{
            array::{Array, DictionaryArray, Int32Array, StringArray},
            datatypes::Int32Type,
        };

        let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
        let schema = crate::exec::chunk::ChunkSchema::try_new_typed(
            Vec::new(),
            novarocks_type_contract::ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let owner = factory.begin_typed_construction(&schema).unwrap();
        let scratch = factory.begin_typed_construction(&schema).unwrap();
        let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        );
        let values = Arc::new(StringArray::from(vec!["discard".repeat(1024)])) as ArrayRef;
        let original = Arc::downgrade(&values);
        let mut columns = [Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![None, None]),
            values,
        )) as ArrayRef];
        let geometry = compact_selected_views(
            &mut columns,
            Retention::Complete,
            |buffer| OwnerFacts {
                source: Some("fixture"),
                full_capacity: Some(buffer.capacity()),
            },
            owner.as_ref(),
            scratch.as_ref(),
            &control,
        )
        .unwrap()
        .unwrap();
        assert_eq!(geometry.referenced_bytes, 0);
        assert_eq!(original.strong_count(), 0);
        let dictionary = columns[0]
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap();
        assert!(dictionary.values().is_empty());
        assert_eq!(dictionary.null_count(), 2);
    }

    #[test]
    fn bounded_retention_refuses_oversized_body_before_requesting_output() {
        use arrow::{
            array::{DictionaryArray, Int32Array, StringArray},
            datatypes::Int32Type,
        };
        use novarocks_type_contract::ValueTypeStorageLifetime;

        struct NoOutput;
        impl InputConstructionOwner for NoOutput {
            fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
                panic!("oversized body should not request output storage")
            }
            fn request(&self, _: Layout) -> Result<(), ConstructionFailure> {
                panic!("oversized body should not allocate from the output owner")
            }
            fn observe_opaque_upper_bound(&self, _: usize) -> Result<(), ConstructionFailure> {
                panic!("oversized body should not invoice the output owner")
            }
            fn observe(
                &self,
                _: usize,
                _: &[crate::exec::chunk::ArrayPathStep],
                _: ArrayNormalizationStep<'_>,
            ) -> Result<(), ConstructionFailure> {
                panic!("oversized body should not prepare output metadata")
            }
        }

        let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
        let schema = crate::exec::chunk::ChunkSchema::try_new_typed(
            Vec::new(),
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let scratch = factory.begin_typed_construction(&schema).unwrap();
        let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        );
        let value = "selected".repeat(128);
        let source = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0, 0]),
            Arc::new(StringArray::from(vec![value.as_str(), "unselected"])),
        )) as ArrayRef;
        let mut columns = [source.clone()];
        assert!(matches!(
            compact_selected_views_bounded(
                &mut columns,
                value.len() - 1,
                |_| OwnerFacts::default(),
                &NoOutput,
                scratch.as_ref(),
                &control,
            )
            .unwrap(),
            BoundedCompaction::TooLarge
        ));
        assert!(Arc::ptr_eq(&columns[0], &source));

        let owner = factory.begin_typed_construction(&schema).unwrap();
        assert!(matches!(
            compact_selected_views_bounded(
                &mut columns,
                value.len(),
                |_| OwnerFacts::default(),
                owner.as_ref(),
                scratch.as_ref(),
                &control,
            )
            .unwrap(),
            BoundedCompaction::Ready(Some(_))
        ));
        assert!(!Arc::ptr_eq(&columns[0], &source));
    }
}
