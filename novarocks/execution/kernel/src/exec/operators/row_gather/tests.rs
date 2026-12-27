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

use super::*;
use crate::exec::{
    chunk::ChunkSchema,
    shared_stage::stage_completion::tests::{Control, fixture},
};
use arrow::{
    array::{Array, FixedSizeBinaryArray, Int32Array, LargeListArray, ListArray, StringArray},
    buffer::{Buffer, NullBuffer, OffsetBuffer},
    datatypes::{DataType, Field, Schema},
};
use novarocks_local_program::SlotId;
use novarocks_scalar_types::FunctionValueType;
fn schema(
    types: &[FunctionValueType],
    ids: &[u32],
    owner: &dyn InputConstructionOwner,
) -> ChunkSchemaRef {
    let fields = types
        .iter()
        .zip(ids)
        .map(|(ty, id)| Field::new(format!("c{id}"), ty.data_type().clone(), ty.nullable()))
        .collect::<Vec<_>>();
    let ids = ids.iter().map(|&id| SlotId::new(id)).collect::<Vec<_>>();
    let layout =
        crate::exec::chunk::typed_fixture::layout(Arc::new(Schema::new(fields)), &ids, types);
    ChunkSchema::from_compiled_layout_owned_observed::<ConstructionFailure>(
        &layout,
        owner.storage_lifetime(),
        |layout| owner.request(layout),
        |units| {
            owner.observe(
                0,
                &[],
                crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork { units },
            )
        },
    )
    .unwrap()
}
fn fixed_struct_type(child_nullable: bool, width: i32) -> DataType {
    DataType::Struct(
        vec![Arc::new(Field::new(
            "f",
            DataType::FixedSizeBinary(width),
            child_nullable,
        ))]
        .into(),
    )
}
fn permissive_fixed_struct(parent_valid: Vec<bool>) -> ArrayRef {
    use arrow::{array::StructArray, buffer::NullBuffer};
    let child = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        [Some([1, 2, 3, 4]), None, Some([5, 6, 7, 8])].into_iter(),
        4,
    )
    .unwrap();
    let DataType::Struct(fields) = fixed_struct_type(true, 4) else {
        unreachable!()
    };
    Arc::new(StructArray::new(
        fields,
        vec![Arc::new(child)],
        Some(NullBuffer::from(parent_valid)),
    ))
}

#[test]
fn join_source_projection_preserves_active_required_null_and_width_rejections() {
    use crate::runtime::task::ExecutionFailureCause;
    use novarocks_value_arrays::{ValueError, ValueViolation};

    let (owner, _tracker) = fixture();
    let target = schema(
        &[FunctionValueType::new(fixed_struct_type(false, 4), true)],
        &[2],
        owner.as_ref(),
    );
    let storage = owner.storage_lifetime();
    let good = permissive_fixed_struct(vec![true, false, true]);
    let projected = project_source(
        &good,
        &target.slots()[0],
        &storage,
        owner.as_ref(),
        &Control,
    )
    .unwrap();
    assert_eq!(projected.data_type(), target.slots()[0].data_type());
    let bad = permissive_fixed_struct(vec![true, true, true]);
    let failure = project_source(&bad, &target.slots()[0], &storage, owner.as_ref(), &Control)
        .unwrap_err()
        .into_execution();
    assert!(matches!(
        failure.cause(),
        ExecutionFailureCause::Domain(cause)
            if matches!(cause.downcast_ref::<ValueError>(),
                Some(ValueError::Invariant(ValueViolation::RequiredNull)))
    ));
    let wrong_width = schema(
        &[FunctionValueType::new(fixed_struct_type(false, 3), true)],
        &[2],
        owner.as_ref(),
    );
    let width_failure = project_source(
        &good,
        &wrong_width.slots()[0],
        &storage,
        owner.as_ref(),
        &Control,
    )
    .unwrap_err()
    .into_execution();
    assert!(matches!(
        width_failure.cause(),
        ExecutionFailureCause::Domain(cause)
            if matches!(cause.downcast_ref::<ValueError>(),
                Some(ValueError::Invariant(ValueViolation::Layout)))
    ));
    let fast = project_source(
        &projected,
        &target.slots()[0],
        &storage,
        owner.as_ref(),
        &Control,
    )
    .unwrap();
    assert!(Arc::ptr_eq(&projected, &fast));
}

#[test]
fn join_source_projection_preserves_original_cancellation_and_owner_refusal() {
    use crate::exec::chunk::ArrayPathStep;
    struct Cancelled;
    impl KernelEvaluationControl for Cancelled {
        fn checkpoint(&self, _: u32) -> Result<(), novarocks_functions::KernelFailure> {
            Err(novarocks_functions::KernelFailure::Cancelled)
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), novarocks_functions::KernelFailure> {
            panic!("projection must not wait")
        }
    }
    struct RefuseRequests<'a>(&'a dyn InputConstructionOwner);
    impl InputConstructionOwner for RefuseRequests<'_> {
        fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
            self.0.storage_lifetime()
        }
        fn request(&self, _: std::alloc::Layout) -> Result<(), ConstructionFailure> {
            Err(ConstructionFailure::Control(
                novarocks_scalar_types::CompileControlError::ResourceExhausted,
            ))
        }
        fn observe_opaque_upper_bound(&self, bytes: usize) -> Result<(), ConstructionFailure> {
            self.0.observe_opaque_upper_bound(bytes)
        }
        fn observe(
            &self,
            ordinal: usize,
            path: &[ArrayPathStep],
            step: ArrayNormalizationStep<'_>,
        ) -> Result<(), ConstructionFailure> {
            self.0.observe(ordinal, path, step)
        }
    }
    let (owner, _tracker) = fixture();
    let target = schema(
        &[FunctionValueType::new(fixed_struct_type(false, 4), true)],
        &[2],
        owner.as_ref(),
    );
    let source = permissive_fixed_struct(vec![true, false, true]);
    let storage = owner.storage_lifetime();
    let cancelled = project_source(
        &source,
        &target.slots()[0],
        &storage,
        owner.as_ref(),
        &Cancelled,
    )
    .unwrap_err();
    assert!(matches!(
        cancelled,
        RowGatherError::Kernel(novarocks_functions::KernelFailure::Cancelled)
    ));
    let refused = project_source(
        &source,
        &target.slots()[0],
        &storage,
        &RefuseRequests(owner.as_ref()),
        &Control,
    )
    .unwrap_err()
    .into_execution();
    assert_eq!(
        refused,
        ExecutionFailure::from(ConstructionFailure::Control(
            novarocks_scalar_types::CompileControlError::ResourceExhausted,
        ))
    );
}

use crate::runtime::{layout_probe::LayoutProbe, runtime_state::RuntimeErrorState};

struct Harness {
    error: Arc<RuntimeErrorState>,
    probe: Arc<LayoutProbe>,
    control: RuntimeKernelControl,
}

impl Harness {
    fn new() -> Self {
        let error = Arc::new(RuntimeErrorState::default());
        let probe = LayoutProbe::new("page gather");
        let factory = crate::exec::operators::aggregate_fixture::runtime_construction_factory(
            probe.clone(),
            error.clone(),
        );
        let mut control = RuntimeKernelControl::new(error.clone());
        control.bind_construction_factory(factory);
        Self {
            error,
            probe,
            control,
        }
    }

    fn creation<'a>(&'a self, schema: &'a ChunkSchemaRef) -> SortCreation<'a> {
        SortCreation::new(self.control.construction_factory().unwrap(), schema)
    }
}

fn policy() -> ScanOutputPolicy {
    ScanOutputPolicy {
        max_rows: std::num::NonZeroU32::new(8192).unwrap(),
        soft_target_new_column_bytes: 1024 * 1024,
    }
}

fn source(columns: Vec<(DataType, ArrayRef)>) -> Arc<Chunk> {
    let types: Vec<_> = columns
        .iter()
        .map(|(ty, _)| FunctionValueType::new(ty.clone(), true))
        .collect();
    let ids: Vec<_> = (1..=types.len() as u32).collect();
    let (owner, _tracker) = fixture();
    let schema = schema(&types, &ids, owner.as_ref());
    let rows = columns[0].1.len();
    Arc::new(
        Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            schema,
            columns.into_iter().map(|(_, a)| a).collect(),
            rows,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )
        .unwrap(),
    )
}

fn integers(values: &[i32]) -> (DataType, ArrayRef) {
    (DataType::Int32, Arc::new(Int32Array::from(values.to_vec())))
}

fn keys(chunk: &Chunk) -> &[i32] {
    chunk.columns()[0]
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .as_ref()
}

#[test]
fn source_replacement_and_repeated_rows_keep_the_original_addresses_until_assembly() {
    let h = Harness::new();
    let first = source(vec![integers(&[1, 3])]);
    let old = Arc::downgrade(&first);
    let schema = first.chunk_schema_ref();
    let second = source(vec![integers(&[2, 4])]);
    let mut page = PageGather::default();
    for (input, row) in [(&first, 0), (&second, 0), (&first, 0), (&first, 1)] {
        assert!(page.push(input, row, policy(), &h.control).unwrap());
    }
    assert_eq!(page.page.as_ref().unwrap().sources.len(), 2);
    drop(first);
    assert_eq!(old.strong_count(), 1);
    let next = source(vec![integers(&[5, 6])]);
    assert!(page.push(&next, 0, policy(), &h.control).unwrap());
    let out = page.finish(&h.creation(&schema), &h.control).unwrap();
    assert_eq!(keys(&out), [1, 2, 1, 3, 5]);
    assert_ne!(keys(&out).as_ptr(), keys(&second).as_ptr());
    assert_eq!(old.strong_count(), 0);
    assert!(page.is_empty());
}

#[test]
fn whole_batch_handoff_and_wide_first_row_keep_exact_buffers() {
    let h = Harness::new();
    let input = source(vec![integers(&[1, 2])]);
    let schema = input.chunk_schema_ref();
    let mut page = PageGather::default();
    for row in 0..2 {
        assert!(page.push(&input, row, policy(), &h.control).unwrap());
    }
    let full = page.finish(&h.creation(&schema), &h.control).unwrap();
    assert!(std::ptr::eq(input.record_batch(), full.record_batch()));
    let tiny = ScanOutputPolicy {
        soft_target_new_column_bytes: 1,
        ..policy()
    };
    assert!(page.push(&input, 0, tiny, &h.control).unwrap());
    assert!(!page.push(&input, 1, tiny, &h.control).unwrap());
    assert_eq!(page.len(), 1);
    assert_eq!(
        keys(&page.finish(&h.creation(&schema), &h.control).unwrap()),
        [1]
    );
    assert!(page.push(&input, 1, tiny, &h.control).unwrap());
    let tail = page.finish(&h.creation(&schema), &h.control).unwrap();
    assert_eq!(keys(&tail), [2]);
    assert_eq!(keys(&tail).as_ptr(), keys(&input)[1..].as_ptr());
}

#[test]
fn masked_string_spans_split_pages_and_rejected_rows_are_retried_exactly_once() {
    let h = Harness::new();
    for span in [600 * 1024, 0] {
        let batch = |ids: &[i32]| {
            source(vec![
                integers(ids),
                (
                    DataType::Utf8,
                    Arc::new(StringArray::new(
                        OffsetBuffer::new(vec![0, span, span].into()),
                        Buffer::from_vec(vec![b'x'; span as usize]),
                        Some(NullBuffer::from(vec![false, true])),
                    )),
                ),
            ])
        };
        let left = batch(&[1, 3]);
        let right = batch(&[2, 4]);
        let schema = left.chunk_schema_ref();
        let creation = h.creation(&schema);
        let mut page = PageGather::default();
        let mut outputs = vec![];
        for (input, row) in [(&left, 0), (&right, 0), (&left, 1), (&right, 1)] {
            if !page.push(input, row, policy(), &h.control).unwrap() {
                let held = page.page.as_ref().unwrap();
                assert_eq!(held.size.extent.bytes, span as u128 + 8);
                assert_eq!(held.size.totals, [span as usize]);
                assert_eq!(held.sources.len(), 1);
                outputs.push(page.finish(&creation, &h.control).unwrap());
                assert!(page.push(input, row, policy(), &h.control).unwrap());
            }
        }
        outputs.push(page.finish(&creation, &h.control).unwrap());
        let actual: Vec<_> = outputs.iter().map(|c| keys(c).to_vec()).collect();
        if span == 0 {
            assert_eq!(actual, [vec![1, 2, 3, 4]]);
        } else {
            assert_eq!(actual, [vec![1], vec![2, 3, 4]]);
        }
        for chunk in outputs {
            for (row, id) in keys(&chunk).iter().enumerate() {
                assert_eq!(chunk.columns()[1].is_null(row), *id <= 2);
            }
        }
    }
}

#[test]
fn list_child_carriers_are_aligned_once_before_interleaving() {
    let h = Harness::new();
    let lists = |nullable, values: &[i32]| {
        let child = Arc::new(Field::new("item", DataType::Int32, nullable));
        source(vec![(
            DataType::List(child.clone()),
            Arc::new(ListArray::new(
                child,
                OffsetBuffer::new(vec![0, 1, 2].into()),
                integers(values).1,
                None,
            )),
        )])
    };
    let a = lists(false, &[1, 3]);
    let schema = a.chunk_schema_ref();
    for nullable in [false, true] {
        let b = Arc::new(
            align(
                lists(nullable, &[2, 4]).as_ref().clone(),
                &schema,
                h.control.construction_factory().unwrap(),
                &h.control,
            )
            .unwrap(),
        );
        let mut page = PageGather::default();
        for (input, row) in [(&a, 0), (&b, 0), (&a, 1), (&b, 1)] {
            assert!(page.push(input, row, policy(), &h.control).unwrap());
        }
        let out = page.finish(&h.creation(&schema), &h.control).unwrap();
        let array = out.columns()[0]
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(array.data_type(), schema.slots()[0].data_type());
        assert_eq!(
            array
                .values()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap(),
            &Int32Array::from(vec![1, 2, 3, 4])
        );
    }
}

#[test]
fn nested_offsets_count_physical_children_under_null_and_wide_parents() {
    let h = Harness::new();
    let field = Arc::new(Field::new("item", DataType::Utf8, true));
    let child: ArrayRef = Arc::new(StringArray::from(vec!["abc", "defgh"]));
    let mask = Some(NullBuffer::from(vec![false]));
    let lists = source(vec![(
        DataType::List(field.clone()),
        Arc::new(ListArray::new(
            field.clone(),
            OffsetBuffer::new(vec![0, 2].into()),
            child.clone(),
            mask.clone(),
        )),
    )]);
    let mut page = PageGather::default();
    for _ in 0..2 {
        assert!(page.push(&lists, 0, policy(), &h.control).unwrap());
    }
    let size = &page.page.as_ref().unwrap().size;
    assert_eq!(size.totals, [4, 16]);
    assert_eq!(size.extent.bytes, 2 * (4 + 2 * 4 + 8));
    let out = page
        .finish(&h.creation(&lists.chunk_schema_ref()), &h.control)
        .unwrap();
    let array = out.columns()[0]
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(array.null_count(), 2);
    assert_eq!(array.value_offsets(), [0, 2, 4]);
    let wide: ArrayRef = Arc::new(LargeListArray::new(
        field,
        OffsetBuffer::new(vec![0, 2].into()),
        child,
        mask,
    ));
    let mut totals = vec![0; indexed_value_offset_count(wide.data_type()).unwrap()];
    visit_indexed_value_offsets(
        wide.as_ref(),
        0,
        0,
        &mut |index, span| {
            totals[index] += span;
            Ok(())
        },
        &h.control,
    )
    .unwrap();
    assert_eq!(totals, [8]);
    assert_eq!(
        physical_row_bytes(&wide, 0, &totals, &h.control).unwrap(),
        8 + 2 * 4 + 8
    );
}

#[test]
fn last_narrow_offset_is_atomic_at_the_exact_representation_limit() {
    let column = || {
        (
            DataType::Utf8,
            Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
        )
    };
    let input = source(vec![column(), column()]);
    let (owner, _tracker) = fixture();
    let mut size = PageSize::new(&input, owner.as_ref()).unwrap();
    let limit = i32::MAX as usize;
    for add in [[3, limit - 1], [4, 1]] {
        size.staged.copy_from_slice(&add);
        size.commit(size.preview(&input, 9, policy()).unwrap().unwrap());
    }
    assert_eq!(size.totals, [7, limit]);
    size.staged.copy_from_slice(&[2, 1]);
    assert!(size.preview(&input, 12, policy()).unwrap().is_none());
    assert_eq!(size.totals, [7, limit]);
    assert_eq!((size.extent.rows, size.extent.bytes), (2, 18));
    let mut fresh = PageSize::new(&input, owner.as_ref()).unwrap();
    assert_eq!(fresh.totals, [0, 0]);
    fresh.staged.copy_from_slice(&[1, limit + 1]);
    use novarocks_failure_types::FailureProjection;
    assert_eq!(
        fresh
            .preview(&input, 12, policy())
            .unwrap_err()
            .failure_fact(),
        window_i32_offset_failure(&DataType::Utf8, 0, limit + 1).failure_fact(),
    );
    assert_eq!(fresh.extent.rows, 0);
}

#[test]
fn cancellation_before_assembly_and_failed_growth_release_all_unpublished_sources() {
    for cancel in [true, false] {
        let h = Harness::new();
        let first = source(vec![integers(&[1, 3])]);
        let second = source(vec![integers(&[2, 4])]);
        let aliases = [Arc::downgrade(&first), Arc::downgrade(&second)];
        let schema = first.chunk_schema_ref();
        let mut page = PageGather::default();
        assert!(page.push(&first, 0, policy(), &h.control).unwrap());
        assert!(page.push(&second, 0, policy(), &h.control).unwrap());
        drop((first, second));
        if cancel {
            h.error.set_error(KernelFailure::Cancelled);
            assert_eq!(
                page.finish(&h.creation(&schema), &h.control).unwrap_err(),
                ExecutionFailure::from(KernelFailure::Cancelled)
            );
        } else {
            h.probe.reject_above(0);
            assert!(page.finish(&h.creation(&schema), &h.control).is_err());
        }
        assert!(page.is_empty());
        assert!(aliases.iter().all(|weak| weak.strong_count() == 0));
    }
}

#[test]
fn short_ranges_share_ordinary_values_but_rebuild_only_reachable_view_bytes() {
    use arrow::array::{StringViewArray, StringViewBuilder, StructArray};
    let h = Harness::new();
    for mixed in [false, true] {
        let backing = Buffer::from_vec(vec![b'v'; 128 * 1024]);
        let mut builder = StringViewBuilder::new();
        let index = builder.append_block(backing.clone());
        for offset in [0, 32, 64, 96] {
            builder.try_append_view(index, offset, 32).unwrap();
        }
        let leaf = Arc::new(builder.finish()) as ArrayRef;
        let ty = DataType::Struct(vec![Field::new("v", DataType::Utf8View, true)].into());
        let DataType::Struct(fields) = &ty else {
            unreachable!()
        };
        let nested = Arc::new(StructArray::new(
            fields.clone(),
            vec![leaf.clone()],
            Some(NullBuffer::from(vec![true, true, false, true])),
        ));
        let input = source(vec![
            integers(&[1, 2, 3, 4]),
            integers(&[1, 2, 3, 4]),
            (DataType::Utf8View, leaf),
            (ty, nested),
        ]);
        let mut page = PageGather::default();
        for row in if mixed { [2, 1] } else { [1, 2] } {
            assert!(page.push(&input, row, policy(), &h.control).unwrap());
        }
        let out = page
            .finish(&h.creation(&input.chunk_schema_ref()), &h.control)
            .unwrap();
        for col in 0..2 {
            let old = input.columns()[col]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let new = out.columns()[col]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(new.values().as_ptr() == old.values()[1..].as_ptr(), !mixed);
        }
        assert_eq!(keys(&out), if mixed { [3, 2] } else { [2, 3] });
        let parent = out.columns()[3]
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!((parent.is_null(0), parent.is_null(1)), (mixed, !mixed));
        let view = out.columns()[2]
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let child = parent
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(view.value(0), "v".repeat(32));
        assert_eq!(child.value(usize::from(mixed)), "v".repeat(32));
        assert_eq!(
            view.data_buffers()[0].data_ptr(),
            child.data_buffers()[0].data_ptr()
        );
        assert_ne!(view.data_buffers()[0].data_ptr(), backing.data_ptr());
        let alias = input.columns()[2].clone();
        drop(input);
        let backing = backing
            .into_mutable()
            .expect_err("external alias still holds the original buffer");
        drop(alias);
        assert!(backing.into_mutable().is_ok());
    }
}
