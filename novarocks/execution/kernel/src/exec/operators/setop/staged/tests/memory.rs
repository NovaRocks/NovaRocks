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

use super::super::frame::Phase;
use super::fixtures::{Fixture, turn};
use crate::exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema};
use arrow::{
    array::{ArrayRef, DictionaryArray, Int32Array, StringArray, StringViewArray},
    datatypes::{DataType, Field, Int32Type},
};
use novarocks_local_program::SetOpKind;
use novarocks_local_program::SlotId;
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use std::sync::Arc;

#[test]
fn original_tracker_owns_published_index_and_membership_storage() {
    let fixture = Fixture::new(
        SetOpKind::Intersect,
        &FunctionValueType::new(DataType::Int32, true),
        3,
    );
    let tracker = fixture.tracker.clone();
    let initial = tracker.current();
    fixture.input(0, Arc::new(Int32Array::from_iter_values(0..5000)));
    fixture.input(1, Arc::new(Int32Array::from_iter_values(5000..10000)));
    fixture.finalize(&mut fixture.workers());
    let artifact = fixture
        .frame
        .completion
        .published()
        .unwrap()
        .unwrap()
        .artifact;
    let bitmap_bytes = (10000usize * 3).div_ceil(64) * std::mem::size_of::<u64>();
    assert_eq!(
        artifact.bits.word_count(),
        bitmap_bytes / std::mem::size_of::<u64>()
    );
    assert!(tracker.current() >= initial + bitmap_bytes as i64);
    drop(fixture);
    assert!(tracker.current() >= bitmap_bytes as i64);
    drop(artifact);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn captured_inputs_are_released_before_bitmap_initialization() {
    let fixture = Fixture::new(
        SetOpKind::Intersect,
        &FunctionValueType::new(DataType::Int32, true),
        2,
    );
    let captured = Arc::new(Int32Array::from_iter_values(0..96));
    let captured_weak = Arc::downgrade(&captured);
    fixture.input(0, captured);
    fixture.input(1, Arc::new(Int32Array::from_iter_values(12..128)));
    let mut workers = fixture.workers();
    let work = fixture.work();
    for _ in 0..2000 {
        if workers[0].settled_key_build() {
            break;
        }
        workers[0].step(&fixture.frame, &mut turn(), &work).unwrap();
    }
    assert!(workers[0].settled_key_build());
    assert!(captured_weak.upgrade().is_some());
    assert!(matches!(
        fixture.frame.observe(true).unwrap(),
        Phase::WaitingForKeyWorkers
    ));

    for worker in &mut workers[1..] {
        worker.step(&fixture.frame, &mut turn(), &work).unwrap();
        assert!(worker.settled_key_build());
    }
    assert!(matches!(
        fixture.frame.observe(true).unwrap(),
        Phase::Bitmap(_)
    ));
    assert!(captured_weak.upgrade().is_none());
}

fn typed_dictionary_chunk(array: ArrayRef, ty: &FunctionValueType) -> Chunk {
    let rows = array.len();
    let storage = ValueTypeStorageLifetime::pure();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(1),
        Arc::new(Field::new(
            "value",
            array.data_type().clone(),
            ty.nullable(),
        )),
        ty.typed_binding().clone(),
        None,
        storage.clone(),
    )
    .unwrap();
    Chunk::try_new_typed_with_columns_owned_observed::<crate::runtime::task::ExecutionFailure, _>(
        Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap()),
        vec![array],
        rows,
        storage,
        |_| Ok(()),
    )
    .unwrap()
}

#[test]
fn captured_dictionary_page_keeps_selected_keys_without_the_original_bottom() {
    use crate::exec::pipeline::test_driver::TestDriver;
    use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};
    use std::ptr::NonNull;

    let ty = FunctionValueType::new(DataType::Utf8View, true);
    let fixture = Fixture::new(SetOpKind::Intersect, &ty, 2);
    let city = "the actual selected value of this dictionary";
    let mut original = vec![b'a'; 16 * 1024];
    let start = i32::try_from(original.len()).unwrap();
    original.extend_from_slice(city.as_bytes());
    let past = i32::try_from(original.len()).unwrap();
    let original = Arc::new(original);
    let weak_body = Arc::downgrade(&original);
    // SAFETY: the Arc keeps the initialized and immutable Vec allocation
    // alive for all aliases to this original Arrow body.
    let body = unsafe {
        Buffer::from_custom_allocation(
            NonNull::new(original.as_ptr().cast_mut()).unwrap(),
            original.len(),
            original,
        )
    };
    let values = Arc::new(StringArray::new(
        OffsetBuffer::new(vec![0, start, past, past].into()),
        body,
        Some(NullBuffer::from(vec![true, true, false])),
    ));
    let weak_values = Arc::downgrade(&values);
    let array = Arc::new(DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(1), None, Some(2), Some(1)]),
        values,
    ));
    let mut operator = fixture.build_operator();
    let mut driver = TestDriver::new(&mut *operator, &fixture.runtime);
    driver
        .input_without_output(typed_dictionary_chunk(array, &ty))
        .unwrap();
    assert!(matches!(
        fixture.frame.observe(false).unwrap(),
        Phase::Collecting
    ));
    assert_eq!(weak_values.strong_count(), 0);
    assert_eq!(
        weak_body.strong_count(),
        0,
        "the live captured page owns only the compacted body"
    );
    driver.signal_eos().unwrap();
    assert!(driver.collect_until_finished().unwrap().is_empty());
    fixture.input(
        1,
        Arc::new(StringViewArray::from(Vec::<Option<&str>>::new())),
    );
    fixture.finalize(&mut fixture.workers());
    let artifact = fixture
        .frame
        .completion
        .published()
        .unwrap()
        .unwrap()
        .artifact;
    let work = fixture.work();
    let mut retained = Vec::new();
    for partition in 0..artifact.keys.view.partition_count() {
        let count = artifact.keys.view.key_count(partition).unwrap();
        if count != 0 {
            let output = artifact
                .keys
                .view
                .export_partition_range(
                    partition,
                    0..count,
                    |_| Ok(true),
                    std::slice::from_ref(&ty),
                    &work,
                )
                .unwrap();
            let strings = output.arrays()[0]
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            retained.extend(strings.iter().map(|value| value.map(str::to_owned)));
        }
    }
    retained.sort();
    assert_eq!(retained, [None, Some(city.to_owned())]);
}

#[test]
fn dictionary_probe_releases_its_source_at_the_end_of_each_operation() {
    use crate::{
        exec::pipeline::test_driver::TestDriver,
        runtime::profile::{OperatorProfiles, RuntimeProfile},
    };

    let ty = FunctionValueType::new(DataType::Utf8View, true);
    let fixture = Fixture::new(SetOpKind::Intersect, &ty, 2);
    fixture.input(
        0,
        Arc::new(StringViewArray::from(vec![
            Some("rome"),
            Some("oslo"),
            None,
        ])),
    );
    fixture.input(1, Arc::new(StringViewArray::from(vec!["paris"])));
    fixture.finalize(&mut fixture.workers());
    let artifact = fixture
        .frame
        .completion
        .published()
        .unwrap()
        .unwrap()
        .artifact;
    let values: ArrayRef = Arc::new(StringArray::from(vec![Some("rome"), Some("miss"), None]));
    let identity = Arc::downgrade(&values);
    let batch = |keys: Vec<Option<i32>>| {
        let dictionary = Arc::new(
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(keys), values.clone()).unwrap(),
        );
        typed_dictionary_chunk(dictionary, &ty)
    };
    let mut operator = fixture.probe_operator(0, 0);
    let profiles = OperatorProfiles::new(RuntimeProfile::new("set operation temporary probe"));
    operator.set_profiles(profiles.clone());
    let mut probe = TestDriver::new(&mut *operator, &fixture.runtime);
    probe
        .input_without_output(batch(vec![Some(0), Some(1), None, Some(0)]))
        .unwrap();
    assert_eq!(profiles.unique.counter_value("SetOpProbeHits"), Some(3));
    assert_eq!(Arc::strong_count(&values), 1);
    probe
        .input_without_output(batch(vec![Some(2), Some(1)]))
        .unwrap();
    assert_eq!(profiles.unique.counter_value("SetOpProbeHits"), Some(4));
    assert_eq!(Arc::strong_count(&values), 1);
    drop(values);
    assert!(
        identity.upgrade().is_none(),
        "live probe and published index release the original dictionary after consumption"
    );
    probe.signal_eos().unwrap();
    assert!(probe.collect_until_finished().unwrap().is_empty());
    fixture.probe(
        0,
        1,
        Arc::new(StringViewArray::from(Vec::<Option<&str>>::new())),
    );

    fixture.probe(
        1,
        2,
        Arc::new(StringViewArray::from(vec![Some("rome"), None])),
    );
    fixture.probe(1, 3, Arc::new(StringViewArray::from(vec!["paris"])));
    let work = fixture.work();
    let mut retained = Vec::new();
    let mut first_ordinal = 0;
    for partition in 0..artifact.keys.view.partition_count() {
        let count = artifact.keys.view.key_count(partition).unwrap();
        if count == 0 {
            continue;
        }
        let output = artifact
            .keys
            .view
            .export_partition_range(
                partition,
                0..count,
                |id| artifact.survives(first_ordinal + id, work.control),
                std::slice::from_ref(&ty),
                &work,
            )
            .unwrap();
        let strings = output.arrays()[0]
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        retained.extend(strings.iter().map(|value| value.map(str::to_owned)));
        first_ordinal += count;
    }
    retained.sort();
    assert_eq!(retained, [None, Some("rome".to_owned())]);
}
