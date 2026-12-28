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

use arrow_array::{Array, ArrayRef, Int64Array, StringArray};
use arrow_schema::DataType;
use novarocks_functions::{
    KernelEvaluationControl, KernelFailure,
    selected_copy::{
        CopyConstructionError, CopyError, CopyIndexView, CopyOperationFacts, ExtendSegment,
        InterleaveRows, preflight_empty_construction, preflight_empty_construction_observed,
        preflight_extend_multi_construction, preflight_extend_multi_structure_construction,
        preflight_interleave_construction, preflight_interleave_rows_for_layout_construction,
        preflight_null_arrow_structure_observed, preflight_take_construction,
        preflight_take_structure_construction,
    },
};
use novarocks_scalar_types::{ValueLayout, ValueSchemaCreation, ValueTypeStorageLifetime};
use std::{
    alloc::Layout,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

struct Control(AtomicBool);

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        if self.0.load(Ordering::SeqCst) {
            Err(KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("copy resource author never waits")
    }
}

fn facts(ty: &DataType, sources: &[ArrayRef], choices: &[(usize, usize)]) -> CopyOperationFacts {
    let mut exact = |_: Layout| Ok::<_, std::convert::Infallible>(());
    let mut opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
    preflight_interleave_construction(
        ty,
        sources,
        choices,
        &mut creation,
        &Control(AtomicBool::new(false)),
    )
    .unwrap()
}

#[test]
fn a_shared_row_proof_only_covers_sources_of_the_same_order_and_lengths() {
    let short: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let long: ArrayRef = Arc::new(Int64Array::from(vec![3, 4, 5]));
    let text: [ArrayRef; 2] = [
        Arc::new(StringArray::from(vec!["a", "bcd"])),
        Arc::new(StringArray::from(vec!["e", "f", "gh"])),
    ];
    let choices = [(1, 2), (0, 1), (1, 2)];
    let rows = InterleaveRows::try_new_observed::<CopyError>(&choices, &[2, 3], || Ok(())).unwrap();
    let run = |sources: &[ArrayRef]| {
        let ty = sources[0].data_type();
        let layout = ValueLayout::try_new(ty, ValueTypeStorageLifetime::pure()).unwrap();
        let mut exact = |_: Layout| Ok::<_, std::convert::Infallible>(());
        let mut opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
        preflight_interleave_rows_for_layout_construction(
            &layout,
            ty,
            sources,
            rows,
            &mut creation,
            &Control(AtomicBool::new(false)),
        )
    };
    // Every column of the same sources reuses the proof.
    run(&[short.clone(), long.clone()]).unwrap();
    run(&text).unwrap();
    for sources in [
        vec![long.clone(), short.clone()],
        vec![short.clone()],
        vec![short.clone(), long.clone(), short.clone()],
        vec![short, long.slice(0, 2)],
    ] {
        assert!(matches!(
            run(&sources),
            Err(CopyConstructionError::Copy(CopyError::Invalid(_)))
        ));
    }
}

#[test]
fn original_interleave_invoice_uses_selected_byte_spans_including_null_offsets() {
    // The real Arrow byte constructor copies an offset span for NULL rows.
    // Equal row counts with different selected spans must differ in cost.
    let data = arrow_data::ArrayData::builder(DataType::Utf8)
        .len(2)
        .add_buffer(arrow_buffer::Buffer::from_slice_ref([0i32, 1, 102]))
        .add_buffer(arrow_buffer::Buffer::from_vec(vec![b'x'; 102]))
        .null_bit_buffer(Some(arrow_buffer::Buffer::from_vec(vec![1u8])))
        .build()
        .unwrap();
    let sources: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(data)),
        Arc::new(StringArray::from(vec!["z"])),
    ];
    let short = facts(&DataType::Utf8, &sources, &[(0, 0), (1, 0)]);
    let null_span = facts(&DataType::Utf8, &sources, &[(0, 1), (1, 0)]);
    assert_eq!(
        null_span.retained_new_backing_upper() - short.retained_new_backing_upper(),
        100
    );
    let borrowed: Vec<&dyn Array> = sources.iter().map(AsRef::as_ref).collect();
    let actual = arrow_select::interleave::interleave(&borrowed, &[(0, 1), (1, 0)]).unwrap();
    let actual = actual.as_any().downcast_ref::<StringArray>().unwrap();
    assert!(actual.is_null(0));
    assert_eq!(actual.value_offsets(), &[0, 101, 102]);
    assert_eq!(actual.value(1), "z");
}

#[test]
fn empty_nested_layout_observes_child_offset_allocation_without_source_array() {
    let control = Control(AtomicBool::new(false));
    let mut exact = |_: Layout| Ok::<_, std::convert::Infallible>(());
    let mut opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
    let scalar = ValueLayout::try_new(&DataType::Int64, ValueTypeStorageLifetime::pure()).unwrap();
    let nested = ValueLayout::try_new(
        &DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            DataType::Utf8,
            true,
        ))),
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let scalar_facts = preflight_empty_construction(&scalar, &mut creation, &control).unwrap();
    let nested_facts = preflight_empty_construction(&nested, &mut creation, &control).unwrap();
    assert_eq!(scalar_facts.retained_new_backing_upper(), 0);
    assert_eq!(
        nested_facts.retained_new_backing_upper(),
        2 * size_of::<i32>()
    );
    let array = arrow_array::new_empty_array(nested.data_type());
    let array = array
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap();
    assert_eq!(array.value_offsets(), &[0]);
    let child = array
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(child.value_offsets(), &[0]);
}

// Protect the complete zero-row author used by typed aggregate output.
// The independent Arrow constructor still has one offset for each bytes
// node; the observed port must retain the caller's exact refusal/control.
#[test]
fn empty_observed_full_invoice_keeps_offsets_and_original_creator_cause() {
    #[derive(Debug, PartialEq)]
    enum Cause {
        Stopped,
        Refused,
    }
    for (ty, backing) in [
        (DataType::Utf8, size_of::<i32>()),
        (
            DataType::List(Arc::new(arrow_schema::Field::new(
                "item",
                DataType::Utf8,
                true,
            ))),
            2 * size_of::<i32>(),
        ),
    ] {
        let layout = ValueLayout::try_new(&ty, ValueTypeStorageLifetime::pure()).unwrap();
        let mut charged = 0;
        let mut request = |_: Layout| Ok::<_, Cause>(());
        let mut opaque = |bytes| {
            charged += bytes;
            Ok::<_, Cause>(())
        };
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
        let facts =
            preflight_empty_construction_observed(&layout, &mut creation, &mut |_| Ok(())).unwrap();
        assert_eq!(facts.retained_new_backing_upper(), backing);
        assert_eq!(charged, facts.operation_peak_bytes());
        assert!(charged > facts.metadata_upper_bytes());
        let array = arrow_array::new_empty_array(&ty);
        assert_eq!(array.len(), 0);
        let bytes = if let Some(list) = array.as_any().downcast_ref::<arrow_array::ListArray>() {
            assert_eq!(list.value_offsets(), &[0]);
            list.values().as_ref()
        } else {
            array.as_ref()
        };
        assert_eq!(
            bytes
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value_offsets(),
            &[0]
        );

        let mut opaque = |_: usize| Err(Cause::Refused);
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
        assert!(matches!(
            preflight_empty_construction_observed(&layout, &mut creation, &mut |_| Ok(()),),
            Err(CopyConstructionError::Creator(Cause::Refused))
        ));
        // A stop in the borrowed walk occurs before an opaque admission.
        assert!(matches!(
            preflight_empty_construction_observed(&layout, &mut creation, &mut |_| Err(
                Cause::Stopped
            ),),
            Err(CopyConstructionError::Creator(Cause::Stopped))
        ));
    }
}

#[test]
fn copy_creator_refusal_preserves_original_cause_before_cancelled_tail() {
    #[derive(Debug, PartialEq)]
    struct Refusal(u32);
    let control = Control(AtomicBool::new(false));
    let mut exact = |_: Layout| Ok::<_, Refusal>(());
    let mut opaque = |_: usize| {
        control.0.store(true, Ordering::SeqCst);
        Err(Refusal(71))
    };
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
    let sources: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![1]))];
    assert!(matches!(
        preflight_interleave_construction(
            &DataType::Int64,
            &sources,
            &[(0, 0)],
            &mut creation,
            &control
        ),
        Err(CopyConstructionError::Creator(Refusal(71)))
    ));
}

#[test]
fn paired_take_and_extend_keep_original_facts_without_billing_payload_to_structure() {
    fn check(array: &dyn Array) -> (usize, usize, CopyOperationFacts) {
        let indices = arrow_array::UInt32Array::from(vec![0, 0]);
        let mut temporary_bytes = 0usize;
        let mut retained_bytes = 0usize;
        // Separate accumulators reflect the actual paired request channels.
        let mut opaque_bytes = 0usize;
        let mut work = |_| Ok::<_, std::convert::Infallible>(());
        let paired = {
            let mut exact = |layout: Layout| {
                temporary_bytes += layout.size();
                Ok::<_, std::convert::Infallible>(())
            };
            let mut opaque = |bytes| {
                opaque_bytes += bytes;
                Ok::<_, std::convert::Infallible>(())
            };
            let mut retained_exact =
                |_: Layout| panic!("result custody uses its sole opaque author");
            let mut retained_opaque = |bytes| {
                retained_bytes += bytes;
                Ok::<_, std::convert::Infallible>(())
            };
            let mut temporary =
                ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
            let mut retained = ValueSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut retained_exact,
                &mut retained_opaque,
            );
            preflight_take_structure_construction(
                array,
                CopyIndexView::UInt32(&indices),
                &mut temporary,
                &mut retained,
                &mut work,
            )
            .unwrap()
        };
        let mut original_exact = |_: Layout| Ok::<_, std::convert::Infallible>(());
        let mut original_opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
        let mut original = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut original_exact,
            &mut original_opaque,
        );
        let full = preflight_take_construction(
            array,
            CopyIndexView::UInt32(&indices),
            &mut original,
            &Control(AtomicBool::new(false)),
        )
        .unwrap();
        assert_eq!(paired.operation_peak_bytes(), full.operation_peak_bytes());
        assert_eq!(
            paired.retained_new_backing_upper(),
            full.retained_new_backing_upper()
        );
        assert_eq!(paired.metadata_upper_bytes(), full.metadata_upper_bytes());
        let actual = arrow_select::take::take(array, &indices, None).unwrap();
        assert_eq!(actual.len(), 2);
        let segment = ExtendSegment {
            source: 0,
            start: 0,
            len: 1,
            repeats: 2,
            nulls: 0,
        };
        let mut exact = |_: Layout| Ok::<_, std::convert::Infallible>(());
        let mut opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
        let mut retained_exact = |_: Layout| Ok::<_, std::convert::Infallible>(());
        let mut retained_opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
        let mut temporary =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
        let mut retained = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut retained_exact,
            &mut retained_opaque,
        );
        let paired_extend = preflight_extend_multi_structure_construction(
            &[array],
            &[segment],
            2,
            &mut temporary,
            &mut retained,
            &mut work,
        )
        .unwrap();
        let full_extend = preflight_extend_multi_construction(
            &[array],
            &[segment],
            2,
            &mut original,
            &Control(AtomicBool::new(false)),
        )
        .unwrap();
        assert_eq!(
            paired_extend.operation_peak_bytes(),
            full_extend.operation_peak_bytes()
        );
        assert_eq!(
            paired_extend.retained_new_backing_upper(),
            full_extend.retained_new_backing_upper()
        );
        assert_eq!(
            paired_extend.metadata_upper_bytes(),
            full_extend.metadata_upper_bytes()
        );
        (temporary_bytes + opaque_bytes, retained_bytes, paired)
    }
    let short = StringArray::from(vec!["x"]);
    let long_text = "x".repeat(1024 * 1024);
    let long = StringArray::from(vec![long_text.as_str()]);
    let a = check(&short);
    let b = check(&long);
    assert_eq!((a.0, a.1), (b.0, b.1));
    assert!(b.2.retained_new_backing_upper() > a.2.retained_new_backing_upper());
    assert!(a.0 > 0 && a.1 > 0);
}

#[test]
fn paired_structural_work_and_each_request_preserve_first_caller_without_tail() {
    #[derive(Clone, Debug, PartialEq)]
    enum Event {
        Work(bool),
        TemporaryExact(usize),
        TemporaryOpaque(usize),
        Retained(usize),
    }
    fn run(
        extend: bool,
        refuse: Option<usize>,
        cause: Arc<u32>,
    ) -> (
        Result<CopyOperationFacts, CopyConstructionError<Arc<u32>>>,
        Vec<Event>,
    ) {
        let trace = std::cell::RefCell::new(Vec::new());
        let observe = |event| {
            let mut trace = trace.borrow_mut();
            trace.push(event);
            if refuse == Some(trace.len() - 1) {
                Err(cause.clone())
            } else {
                Ok(())
            }
        };
        let mut exact = |layout: Layout| observe(Event::TemporaryExact(layout.size()));
        let mut opaque = |bytes| observe(Event::TemporaryOpaque(bytes));
        let mut retained_exact =
            |_: Layout| panic!("result custody has no additional wrapper request");
        let mut retained_opaque = |bytes| observe(Event::Retained(bytes));
        let mut temporary =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
        let mut retained = ValueSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut retained_exact,
            &mut retained_opaque,
        );
        let mut work = |boundary| observe(Event::Work(boundary));
        let array = Int64Array::from(vec![Some(10), None]);
        let indices = arrow_array::UInt32Array::from(vec![Some(1), None, Some(0)]);
        let result = if extend {
            let segment = ExtendSegment {
                source: 0,
                start: 0,
                len: 2,
                repeats: 1,
                nulls: 1,
            };
            preflight_extend_multi_structure_construction(
                &[&array],
                &[segment],
                3,
                &mut temporary,
                &mut retained,
                &mut work,
            )
        } else {
            preflight_take_structure_construction(
                &array,
                CopyIndexView::UInt32(&indices),
                &mut temporary,
                &mut retained,
                &mut work,
            )
        };
        (result, trace.into_inner())
    }
    let cause = Arc::new(71);
    for extend in [false, true] {
        let (result, trace) = run(extend, None, cause.clone());
        result.unwrap();
        assert!(
            trace
                .iter()
                .any(|event| matches!(event, Event::TemporaryExact(_)))
        );
        assert!(
            trace
                .iter()
                .any(|event| matches!(event, Event::TemporaryOpaque(_)))
        );
        assert!(matches!(trace.last(), Some(Event::Retained(bytes)) if *bytes > 0));
        for boundary in 0..trace.len() {
            let (result, actual) = run(extend, Some(boundary), cause.clone());
            match result {
                Err(CopyConstructionError::Creator(error)) => {
                    assert!(Arc::ptr_eq(&error, &cause))
                }
                other => panic!("wrong original cause: {other:?}"),
            }
            assert_eq!(actual, trace[..=boundary]);
        }
    }
}

#[test]
fn borrowed_null_arrow_structure_uses_original_dictionary_constructor() {
    let ty = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let mut bytes = 0;
    let facts = {
        let mut exact = |_: Layout| panic!("null structure is an opaque library constructor");
        let mut opaque = |value| {
            bytes += value;
            Ok::<_, std::convert::Infallible>(())
        };
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
        let mut work = |_| Ok::<_, std::convert::Infallible>(());
        let facts =
            preflight_null_arrow_structure_observed(&ty, 3, &mut creation, &mut work).unwrap();
        let actual = arrow_array::new_null_array(&ty, 3);
        assert_eq!(actual.data_type(), &ty);
        assert_eq!(actual.null_count(), 3);
        facts
    };
    assert_eq!(bytes, facts.metadata_upper_bytes());
    assert!(facts.retained_new_backing_upper() > 0);
}
