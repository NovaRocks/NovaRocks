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

//! Symbolic geometry probes. Real host grant/rollback/custody is exercised in
//! Execution, not inferred from these arithmetic-only tests.
use super::*;
use arrow_array::{Int64Array, ListArray, StringArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::Field;

#[test]
fn by_copy_joint_invoice_optional_sink_keeps_original_work_and_extent_author() {
    let values: ArrayRef = Arc::new(StringArray::from(vec![
        Some("a"),
        None,
        Some("large selected bytes"),
    ]));
    let source = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 1, 1, 3])),
        values,
        None,
    )
    .unwrap();
    let indices = [Some(2), None, Some(0), Some(2)];
    let mut original = Vec::new();
    super::super::preflight_take(&source, &indices, |b| {
        original.push(b);
        Ok(())
    })
    .unwrap();
    let mut actual = Vec::new();
    let mut invoice = CopyInvoiceTotals::default();
    super::super::preflight_take_with_invoice(
        &source,
        &indices,
        |b| {
            actual.push(b);
            Ok(())
        },
        |_| Ok(()),
        None,
        ScratchCoverage::RecursiveSelections,
        Some(&mut invoice),
    )
    .unwrap();
    assert_eq!(
        actual, original,
        "no new default/success checkpoint or second value walk"
    );
    let facts = invoice.finish(0).unwrap();
    assert!(facts.operation_peak_bytes() > facts.retained_new_backing_upper());
    assert!(facts.retained_new_backing_upper() >= 2 * "large selected bytes".len());
    assert!(facts.copied_root.is_none());
}
#[test]
fn by_copy_joint_invoice_result_identity_cannot_be_reused_for_another_copy() {
    let original: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let another: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let mut facts = CopyInvoiceTotals::default().finish(0).unwrap();
    assert!(!facts.matches_original_copy(&original));
    facts.bind_original_copy(&original);
    assert!(facts.matches_original_copy(&original));
    assert!(
        !facts.matches_original_copy(&another),
        "equal bytes are not the same allocation/use occurrence"
    );
}

#[test]
fn by_copy_joint_invoice_original_empty_nested_offsets_are_actual_backing() {
    use arrow_array::types::{Int8Type, Int16Type};
    use arrow_array::{DictionaryArray, Int8Array, ListViewArray, RunArray, StructArray};
    let strings: ArrayRef = Arc::new(StringArray::from(vec!["original nonempty"]));
    let item = Arc::new(Field::new("original_item", DataType::Utf8, true));
    let list: ArrayRef = Arc::new(
        ListArray::try_new(
            item.clone(),
            OffsetBuffer::new(vec![0_i32, 1].into()),
            strings.clone(),
            None,
        )
        .unwrap(),
    );
    let structure: ArrayRef = Arc::new(
        StructArray::try_new(
            vec![Arc::new(Field::new(
                "nested",
                list.data_type().clone(),
                true,
            ))]
            .into(),
            vec![list.clone()],
            None,
        )
        .unwrap(),
    );
    let view: ArrayRef = Arc::new(
        ListViewArray::try_new(
            item,
            vec![0_i32].into(),
            vec![1_i32].into(),
            strings.clone(),
            None,
        )
        .unwrap(),
    );
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0_i8]), strings.clone()).unwrap(),
    );
    let run: ArrayRef = Arc::new(
        RunArray::<Int16Type>::try_new(
            &arrow_array::Int16Array::from(vec![1_i16]),
            strings.as_ref(),
        )
        .unwrap(),
    );
    fn payload(data: &ArrayData) -> usize {
        data.buffers().iter().map(|b| b.len()).sum::<usize>()
            + data.nulls().map_or(0, |n| n.buffer().len())
            + data.child_data().iter().map(payload).sum::<usize>()
    }
    for source in [strings, list, structure, view, dictionary, run] {
        let indices = UInt32Array::from(Vec::<u32>::new());
        let original = arrow_select::take::take(source.as_ref(), &indices, None).unwrap();
        let mut invoice = CopyInvoiceTotals::default();
        super::super::preflight_take_with_invoice(
            source.as_ref(),
            &[],
            |_| Ok(()),
            |_| Ok(()),
            None,
            ScratchCoverage::RecursiveSelections,
            Some(&mut invoice),
        )
        .unwrap();
        let facts = invoice.finish(0).unwrap();
        assert!(
            facts.retained_new_backing_upper() >= payload(&original.to_data()),
            "empty original carrier {:?} needs its real recursive offset backing",
            source.data_type()
        );
    }
}

#[test]
fn by_copy_original_scratch_counts_inline_entries_and_checks_layout() {
    assert_eq!(
        scratch_payload::<Option<usize>>(1).unwrap(),
        size_of::<Option<usize>>()
    );
    assert_eq!(scratch_payload::<u32>(1).unwrap(), size_of::<u32>());
    assert_eq!(scratch_payload::<u64>(0).unwrap(), 0);
    assert_eq!(scratch_payload::<()>(usize::MAX).unwrap(), 0);
    assert!(scratch_payload::<u64>(usize::MAX).is_err());
}

#[test]
fn take_settles_the_same_output_once_and_preserves_shortfall_refusal() {
    use crate::arrow_result_custody::{custom_buffer_metadata, retain_copied_result_backing};
    use crate::testkit::custody::{Control, Host};
    use arrow_buffer::NullBuffer;

    let source: ArrayRef = Arc::new(Int64Array::from(vec![41, 43]));
    let indices = UInt32Array::from(vec![1]);
    let original = arrow_select::take::take(source.as_ref(), &indices, None).unwrap();
    let capacity = original.to_data().buffers()[0].capacity();
    let retained = capacity + custom_buffer_metadata();
    let run = |with_index_bitmap: bool, grant: usize, refuse: Option<usize>| {
        // The optional all-valid index bitmap adds real temporary traversal
        // work without changing the selected value or its output backing.
        let indices = UInt32Array::new(
            vec![1].into(),
            with_index_bitmap.then(|| NullBuffer::new_valid(1)),
        );
        let sources = CopySources {
            source: source.clone(),
            indices: CopyIndices::UInt32(Arc::new(indices)),
            _original_owner: (),
        };
        let host = Arc::new(Host::default());
        if let Some(at) = refuse {
            host.refuse_at(at, KernelFailure::DeadlineExceeded);
        }
        let control = Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        let mut invoice = CopyInvoiceTotals::default();
        super::super::preflight_take_with_invoice(
            source.as_ref(),
            &[Some(1)],
            |_| Ok(()),
            |_| Ok(()),
            None,
            ScratchCoverage::RecursiveSelections,
            Some(&mut invoice),
        )
        .unwrap();
        let mut facts = invoice.finish(0).unwrap();
        facts.bind_original_copy(&original);
        let charge = OpaqueRetainedCharge::try_new(host.clone()).unwrap();
        let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
        let mut reservation = charge.reserve_operation(grant).unwrap();
        let result = retain_copied_result_backing(
            original.clone(),
            sources,
            charge,
            &mut reservation,
            allocator,
            &facts,
            &mut work,
        );
        let events = host.ledger.lock().unwrap().events.clone();
        let opaque = events
            .iter()
            .enumerate()
            .filter_map(|(i, &(is_opaque, bytes))| is_opaque.then_some((i, bytes)))
            .collect::<Vec<_>>();
        assert_eq!(opaque[0].1, grant);
        if grant < retained {
            assert_eq!(opaque.len(), 2);
            assert_eq!(opaque[1].1, retained - grant);
        } else {
            assert_eq!(opaque.len(), 1);
        }
        if let Some(at) = refuse {
            assert_eq!(opaque[1].0, at);
            assert_eq!(result.err(), Some(KernelFailure::DeadlineExceeded));
            assert_eq!(reservation.remaining_bytes(), grant);
            assert_eq!(host.opaque_bytes(), grant);
            drop(reservation);
        } else {
            let copied = result.unwrap();
            assert_eq!(copied.new_buffer_stock, capacity);
            assert_eq!(copied.values.to_data(), original.to_data());
            assert_eq!(
                reservation.remaining_bytes(),
                grant.saturating_sub(retained)
            );
            drop(reservation);
            let alias = copied.values.to_data().buffers()[0].clone();
            drop(copied);
            assert_eq!(host.opaque_bytes(), retained);
            drop(alias);
        }
        work.finish().unwrap();
        host.zero();
        let units = control.trace.lock().unwrap().iter().sum::<u32>();
        (opaque.last().unwrap().0, units)
    };
    let (_, plain) = run(false, retained, None);
    let (_, bitmap) = run(true, retained, None);
    assert!(bitmap > plain);
    let (at, _) = run(false, capacity, None);
    run(false, capacity, Some(at));
}
