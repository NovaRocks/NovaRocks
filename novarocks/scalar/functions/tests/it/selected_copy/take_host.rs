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

use arrow_array::{Array, ArrayRef, Int64Array, ListArray, StringArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field};
use novarocks_functions::{
    AggregateStateAllocator, KernelEvaluationControl, KernelFailure,
    opaque_memory::OpaqueAllocationHost,
    selected_copy::{
        CopyError, CopyIndices, CopyOperationError, copy_single_utf8_view_in, take_copy_in,
        take_flat_owned_copy_in,
    },
};
use std::sync::Arc;

struct FlatCopyHost(std::sync::atomic::AtomicUsize);

impl OpaqueAllocationHost for FlatCopyHost {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        self.0.fetch_add(bytes, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    fn release_opaque(&self, bytes: usize) {
        let previous = self.0.fetch_sub(bytes, std::sync::atomic::Ordering::SeqCst);
        assert!(previous >= bytes, "release follows the original admission");
    }
}

impl AggregateStateAllocator for FlatCopyHost {
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }
    fn allocate(&self, layout: std::alloc::Layout) -> Result<std::ptr::NonNull<u8>, KernelFailure> {
        self.0
            .fetch_add(layout.size(), std::sync::atomic::Ordering::SeqCst);
        // SAFETY: this fixture implements the original exact layout host.
        match std::ptr::NonNull::new(unsafe { std::alloc::alloc(layout) }) {
            Some(pointer) => Ok(pointer),
            None => {
                self.0
                    .fetch_sub(layout.size(), std::sync::atomic::Ordering::SeqCst);
                Err(KernelFailure::ResourceExhausted)
            }
        }
    }
    unsafe fn release(&self, pointer: std::ptr::NonNull<u8>, layout: std::alloc::Layout) {
        // SAFETY: the original host allocator returns this block and layout.
        unsafe { std::alloc::dealloc(pointer.as_ptr(), layout) };
        let previous = self
            .0
            .fetch_sub(layout.size(), std::sync::atomic::Ordering::SeqCst);
        assert!(previous >= layout.size());
    }
}

struct FlatCopyControl;

impl KernelEvaluationControl for FlatCopyControl {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("flat take does not wait")
    }
}

struct FlatSourceLease(Arc<std::sync::atomic::AtomicBool>);

impl Drop for FlatSourceLease {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn independent_flat_take_releases_source_but_keeps_real_new_backing_until_last_alias() {
    use arrow_array::{
        BooleanArray, Date32Array, FixedSizeBinaryArray, Float64Array, Int32Array,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt64Array,
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let sources: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(false), None, Some(true)])),
        Arc::new(Int32Array::from(vec![Some(i32::MIN), None, Some(i32::MAX)])),
        Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(i64::MAX)])),
        Arc::new(Float64Array::from(vec![Some(-3.0), None, Some(7.5)])),
        Arc::new(Date32Array::from(vec![Some(-1), None, Some(1)])),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some(&[1_u8; 12][..]), None, Some(&[2_u8; 12][..])].into_iter(),
                12,
            )
            .unwrap(),
        ),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some(&[1_u8; 14][..]), None, Some(&[2_u8; 14][..])].into_iter(),
                14,
            )
            .unwrap(),
        ),
        Arc::new(TimestampSecondArray::from(vec![Some(-1), None, Some(1)])),
        Arc::new(TimestampMillisecondArray::from(vec![
            Some(-1_001),
            None,
            Some(1_001),
        ])),
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(-1_000_001),
            None,
            Some(1_000_001),
        ])),
        Arc::new(
            TimestampNanosecondArray::from(vec![Some(-1_000_000_001), None, Some(1_000_000_001)])
                .with_timezone("America/Los_Angeles"),
        ),
        Arc::new(StringArray::from(vec![
            Some("unselected"),
            None,
            Some("α\0Z"),
        ])),
    ];
    for source in sources {
        // A nonzero source offset and an actual NULL are both copied. Expected
        // bytes come from the original Arrow take, not the new custody entry.
        let source = source.slice(1, 2);
        let weak_source = Arc::downgrade(&source);
        let indices = Arc::new(UInt64Array::from(vec![1, 0, 1]));
        let expected = arrow_select::take::take(source.as_ref(), indices.as_ref(), None).unwrap();
        let host = Arc::new(FlatCopyHost(AtomicUsize::new(0)));
        let released = Arc::new(AtomicBool::new(false));
        let copied = take_flat_owned_copy_in(
            source,
            CopyIndices::UInt64(indices),
            FlatSourceLease(released.clone()),
            host.clone(),
            &FlatCopyControl,
        )
        .unwrap();
        assert!(
            released.load(Ordering::SeqCst),
            "the original source lease really exited"
        );
        assert!(weak_source.upgrade().is_none());
        assert_eq!(copied.values().to_data(), expected.to_data());
        assert!(copied.new_buffer_stock() > 0);
        assert!(host.0.load(Ordering::SeqCst) > 0);
        let data = copied.values().to_data();
        let last_buffer = data.buffers()[0].clone();
        drop(data);
        drop(copied);
        assert!(
            host.0.load(Ordering::SeqCst) > 0,
            "a surviving real Buffer still retains its receipt"
        );
        drop(last_buffer);
        assert_eq!(host.0.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn ordinary_take_keeps_source_lease_and_independent_gate_refuses_nested_carrier() {
    use arrow_array::UInt64Array;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let host = Arc::new(FlatCopyHost(AtomicUsize::new(0)));
    let released = Arc::new(AtomicBool::new(false));
    let copied = take_copy_in(
        Arc::new(Int64Array::from(vec![7])),
        CopyIndices::UInt64(Arc::new(UInt64Array::from(vec![0]))),
        FlatSourceLease(released.clone()),
        host.clone(),
        &FlatCopyControl,
    )
    .unwrap();
    assert!(!released.load(Ordering::SeqCst));
    drop(copied);
    assert!(released.load(Ordering::SeqCst));
    assert_eq!(host.0.load(Ordering::SeqCst), 0);
    let source: ArrayRef = arrow_array::new_null_array(
        &DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
        1,
    );
    // Constructing the actual nested ArrayRef does not grant flat admission.
    let refused = take_flat_owned_copy_in(
        source,
        CopyIndices::UInt64(Arc::new(UInt64Array::from(vec![0]))),
        (),
        host.clone(),
        &FlatCopyControl,
    );
    assert!(matches!(
        refused,
        Err(CopyOperationError::Preflight(CopyError::Unsupported(_)))
    ));
    assert_eq!(host.0.load(Ordering::SeqCst), 0);
}

#[test]
fn independent_single_utf8_view_copy_releases_source_and_funds_the_last_result_buffer() {
    use arrow_array::StringViewArray;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let long = "actual long UTF-8 payload 東京";
    let host = Arc::new(FlatCopyHost(AtomicUsize::new(0)));
    let allocator: Arc<dyn AggregateStateAllocator> = host.clone();
    for expected in [Some("UTC"), Some(long), None, Some("")] {
        let source: ArrayRef =
            Arc::new(StringViewArray::from(vec![Some(long), expected]).slice(1, 1));
        let source_value = source.as_any().downcast_ref::<StringViewArray>().unwrap();
        let source_descriptor = source_value.views().inner().data_ptr();
        let source_payload = source_value.data_buffers()[0].data_ptr();
        let source_validity = source_value.nulls().map(|nulls| nulls.buffer().data_ptr());
        let weak = Arc::downgrade(&source);
        let result = copy_single_utf8_view_in(source, &allocator, &FlatCopyControl).unwrap();
        assert!(weak.upgrade().is_none());

        let view = result.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(view.len(), 1);
        assert_ne!(view.views().inner().data_ptr(), source_descriptor);
        assert!(
            view.data_buffers()
                .iter()
                .all(|buffer| buffer.data_ptr() != source_payload)
        );
        if let Some(original) = source_validity {
            assert_ne!(view.nulls().unwrap().buffer().data_ptr(), original);
        }
        match expected {
            Some(expected) => {
                assert_eq!(view.value(0), expected);
                assert!(!view.is_null(0));
            }
            None => assert!(view.is_null(0)),
        }
        let last_buffer = if expected.is_some_and(|value| value.len() > 12) {
            view.data_buffers()[0].clone()
        } else {
            view.views().inner().clone()
        };
        drop(result);
        assert!(host.0.load(Ordering::SeqCst) > 0);
        drop(last_buffer);
        assert_eq!(host.0.load(Ordering::SeqCst), 0);
    }

    for source in [
        Arc::new(StringViewArray::from(vec!["x", "y"])) as ArrayRef,
        Arc::new(StringArray::from(vec!["UTC"])) as ArrayRef,
    ] {
        assert!(copy_single_utf8_view_in(source, &allocator, &FlatCopyControl).is_err());
        assert_eq!(host.0.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn list_and_map_broadcast_copies_keep_their_host_receipt_until_the_last_alias_drops() {
    use arrow_array::{Int32Array, MapArray, StructArray};
    use arrow_buffer::NullBuffer;
    use novarocks_functions::{
        FunctionValueType, test_value_ingress,
        testkit::{CountingAllocator, EvaluationRecorder},
    };
    fn list(nullable: bool) -> ArrayRef {
        let values: ArrayRef = Arc::new(Int32Array::from(vec![
            None,
            Some(7),
            None,
            Some(8),
            None,
            Some(9),
        ]));
        let raw: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::new(
                    Field::new("authored-item", DataType::Int32, true).with_metadata(
                        std::collections::HashMap::<String, String>::from([(
                            "unknown-child-fact".into(),
                            "preserved".into(),
                        )]),
                    ),
                ),
                OffsetBuffer::new(ScalarBuffer::from(vec![0, 3, 3, 5, 6])),
                values,
                nullable.then(|| NullBuffer::from(vec![true, true, false, true])),
            )
            .unwrap(),
        );
        test_value_ingress::array_for_binding(
            &raw,
            &FunctionValueType::new(raw.data_type().clone(), nullable),
        )
        .unwrap()
    }
    fn map(nullable: bool, sorted: bool) -> ArrayRef {
        let keys: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]));
        let values: ArrayRef =
            Arc::new(Int32Array::from(vec![None, Some(20), None, None, Some(50)]));
        let fields = vec![
            Arc::new(Field::new("key", DataType::Int32, false)),
            Arc::new(Field::new("value", DataType::Int32, true).with_metadata(
                std::collections::HashMap::<String, String>::from([(
                    "value-fact".into(),
                    "NULL values still count".into(),
                )]),
            )),
        ]
        .into();
        let entries = StructArray::new(fields, vec![keys, values], None);
        let raw: ArrayRef = Arc::new(
            MapArray::try_new(
                Arc::new(
                    Field::new("actual-entries", entries.data_type().clone(), false).with_metadata(
                        std::collections::HashMap::<String, String>::from([(
                            "entry-fact".into(),
                            "original".into(),
                        )]),
                    ),
                ),
                OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 2, 4, 5])),
                entries,
                nullable.then(|| NullBuffer::from(vec![true, true, false, true])),
                sorted,
            )
            .unwrap(),
        );
        test_value_ingress::array_for_binding(
            &raw,
            &FunctionValueType::new(raw.data_type().clone(), nullable),
        )
        .unwrap()
    }

    use arrow_array::UInt64Array;

    let indices = CopyIndices::UInt64(Arc::new(UInt64Array::from(vec![0; 7])));
    for source in [list(true), map(true, false)] {
        for row in [1, 2, 3] {
            let scalar = source.slice(row, 1);
            let refused = Arc::new(CountingAllocator::new(0));
            assert!(matches!(
                take_copy_in(
                    scalar.clone(),
                    indices.clone(),
                    (),
                    refused.clone(),
                    &EvaluationRecorder::new(false, None)
                ),
                Err(CopyOperationError::Control(
                    KernelFailure::ResourceExhausted
                ))
            ));
            assert_eq!(refused.outstanding(), 0);

            let host = Arc::new(CountingAllocator::new(usize::MAX));
            let copied = take_copy_in(
                scalar,
                indices.clone(),
                (),
                host.clone(),
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
            let copied_bytes = copied.new_buffer_stock();
            let retained = host.outstanding();
            assert!(copied_bytes > 0);
            assert!(retained >= copied_bytes);
            let alias = copied.values().clone();
            drop(copied);
            assert_eq!(host.outstanding(), retained);
            drop(alias);
            assert_eq!(host.outstanding(), 0);
        }
    }
}
