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

//! Compare the private typed host ledger with shared metadata estimates and actual last release.
use crate::opaque_memory::OpaqueRetainedCharge;
use crate::source_custody_direct_tests::{Control, Host};
use crate::source_custody_resources_tests::measured;
use crate::*;
use arrow_array::{types::*, *};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit, UnionFields, UnionMode};
use std::{alloc::Layout, sync::Arc};

fn check(array: ArrayRef) {
    let host = Arc::new(Host::default());
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let before = Arc::strong_count(&array);
    let (prepared, prepare_requests) =
        measured(|| PreparedSourceCustody::<()>::prepare(&array, &mut work));
    let prepared = prepared.unwrap();
    assert_eq!(prepare_requests, (0, 0, 0, 0));
    assert_eq!(Arc::strong_count(&array), before);
    let facts = prepared.request_facts();
    let (source, holder_requests) =
        measured(|| SourceBackingOwner::try_from_owned_direct((), host.clone(), &mut work));
    let source = source.unwrap();
    assert_eq!(holder_requests, (0, 0, 0, 0));
    let holder = SourceBackingOwner::<()>::owned_request_facts().unwrap();
    let ledger = host.ledger.lock().unwrap();
    assert_eq!(
        ledger
            .events
            .iter()
            .filter(|e| !e.0)
            .map(|e| e.1)
            .sum::<usize>(),
        holder.typed().bytes()
    );
    assert_eq!(
        ledger.events.iter().filter(|e| !e.0).count(),
        holder.typed().requests()
    );
    drop(ledger);
    let charge = OpaqueRetainedCharge::try_new(host.clone()).unwrap();
    let mut reservation = charge.reserve_operation(facts.global_peak_upper()).unwrap();
    let at = host.ledger.lock().unwrap().events.len();
    let (result, actual) = measured(|| prepared.retain(&source, &mut reservation, &mut work));
    let result = result.unwrap();
    // The global allocator also sees library overhead outside the inline
    // payload estimate. Check the observed lifetime and the host independently.
    assert!(actual.0 >= actual.2 && actual.2 >= actual.3);
    assert!(actual.1 > 0 && actual.3 >= std::mem::size_of_val(result.as_ref()));
    assert_eq!(facts.global_peak_upper(), facts.global().bytes());
    assert_eq!(facts.global_retained_upper(), facts.global().bytes());
    assert_eq!(reservation.remaining_bytes(), 0);
    let ledger = host.ledger.lock().unwrap();
    assert_eq!(ledger.opaque, facts.global_retained_upper());
    let typed = &ledger.events[at..];
    assert_eq!(typed, &[(false, facts.typed().bytes())]);
    assert_eq!(facts.typed().requests(), 1);
    drop(ledger);
    assert_eq!(
        result.to_data(),
        array.to_data(),
        "original value/type/NULL and offset must be preserved"
    );
    let old_source = SourceBackingOwner::try_from_owned((), host.clone(), &control).unwrap();
    let legacy = retain_source_backing(array.clone(), &old_source, &control).unwrap();
    assert_eq!(legacy.to_data(), result.to_data());
    drop(legacy);
    drop(old_source);
    drop(result);
    drop(source);
    drop(reservation);
    drop(charge);
    host.zero();
}
fn field(data_type: DataType) -> Arc<Field> {
    Arc::new(Field::new("original", data_type, true))
}
#[test]
fn source_custody_resources_all_builtin_empty_carriers_and_nominal_metadata() {
    let mut types = vec![
        DataType::Null,
        DataType::Boolean,
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float16,
        DataType::Float32,
        DataType::Float64,
        DataType::Date32,
        DataType::Date64,
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Binary,
        DataType::LargeBinary,
        DataType::Utf8View,
        DataType::BinaryView,
        DataType::FixedSizeBinary(3),
        DataType::Decimal32(9, 2),
        DataType::Decimal64(18, 2),
        DataType::Decimal128(38, 2),
        DataType::Decimal256(76, 2),
    ];
    for unit in [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ] {
        types.push(DataType::Timestamp(unit, Some("America/New_York".into())));
        types.push(DataType::Duration(unit));
    }
    types.extend([
        DataType::Time32(TimeUnit::Second),
        DataType::Time32(TimeUnit::Millisecond),
        DataType::Time64(TimeUnit::Microsecond),
        DataType::Time64(TimeUnit::Nanosecond),
        DataType::Interval(IntervalUnit::YearMonth),
        DataType::Interval(IntervalUnit::DayTime),
        DataType::Interval(IntervalUnit::MonthDayNano),
        DataType::List(field(DataType::Int64)),
        DataType::LargeList(field(DataType::Int64)),
        DataType::ListView(field(DataType::Int64)),
        DataType::LargeListView(field(DataType::Int64)),
        DataType::FixedSizeList(field(DataType::Int64), 2),
        DataType::Struct(vec![field(DataType::Null)].into()),
        DataType::Struct(Vec::<Field>::new().into()),
    ]);
    let entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                Arc::new(Field::new("key", DataType::Int64, false)),
                field(DataType::Utf8),
            ]
            .into(),
        ),
        false,
    );
    types.push(DataType::Map(Arc::new(entries), false));
    for key in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ] {
        types.push(DataType::Dictionary(
            Box::new(key),
            Box::new(DataType::Utf8),
        ));
    }
    for key in [DataType::Int16, DataType::Int32, DataType::Int64] {
        types.push(DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", key, false)),
            field(DataType::Utf8),
        ));
    }
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        types.push(DataType::Union(
            UnionFields::try_new([127], [Field::new("nominal", DataType::Utf8, true)]).unwrap(),
            mode,
        ));
    }
    for data_type in types {
        check(new_empty_array(&data_type));
    }
}
#[test]
fn source_custody_resources_nonempty_offset_nested_view_union_and_validation_carriers() {
    // The actual recursive custody path, including metadata-only children and
    // empty List offsets, must fit the SAME preconstruction request packet.
    for array in crate::source_custody_direct_tests::nested_custody_cases() {
        check(array.clone());
        check(array.slice(1, 1));
        check(array.slice(0, 0));
    }

    check((Arc::new(Int64Array::from(vec![Some(9), None, Some(3)])) as ArrayRef).slice(1, 2));
    check(
        (Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])) as ArrayRef).slice(1, 2),
    );
    check(
        (Arc::new(StringArray::from(vec![
            Some("prefix"),
            None,
            Some("original"),
        ])) as ArrayRef)
            .slice(1, 2),
    );
    check(
        (Arc::new(LargeStringArray::from(vec![
            Some("prefix"),
            None,
            Some("original"),
        ])) as ArrayRef)
            .slice(1, 2),
    );
    let view = StringViewArray::from(vec![
        Some("inline"),
        None,
        Some("long original out of line payload"),
    ]);
    let mut buffers = view.data_buffers().to_vec();
    buffers.extend((0..512).map(|_| Buffer::from_vec(Vec::<u8>::new())));
    check(
        (Arc::new(
            StringViewArray::try_new(view.views().clone(), buffers, view.nulls().cloned()).unwrap(),
        ) as ArrayRef)
            .slice(1, 2),
    );
    let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6]));
    check(
        (Arc::new(ListArray::new(
            field(DataType::Int64),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 4, 6])),
            values.clone(),
            Some(NullBuffer::from(vec![true, false, true])),
        )) as ArrayRef)
            .slice(1, 2),
    );
    check(
        (Arc::new(ListViewArray::new(
            field(DataType::Int64),
            ScalarBuffer::from(vec![4, 0, 2]),
            ScalarBuffer::from(vec![2, 2, 2]),
            values.clone(),
            None,
        )) as ArrayRef)
            .slice(1, 2),
    );
    let fsl = FixedSizeListArray::new(
        Arc::new(Field::new("required", DataType::Int64, false)),
        2,
        values,
        Some(NullBuffer::from(vec![true, false, true])),
    );
    check((Arc::new(fsl) as ArrayRef).slice(1, 2));
    let inner = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![Some(0), None, Some(1)]),
        Arc::new(StringArray::from(vec!["a", "b"])),
    )
    .unwrap();
    let outer =
        DictionaryArray::<UInt64Type>::try_new(UInt64Array::from(vec![0, 1, 2]), Arc::new(inner))
            .unwrap();
    check((Arc::new(outer) as ArrayRef).slice(1, 2));
    let runs = Int32Array::from(vec![2, 5]);
    let values = StringArray::from(vec![Some("a"), None]);
    check(
        (Arc::new(RunArray::<Int32Type>::try_new(&runs, &values).unwrap()) as ArrayRef).slice(1, 3),
    );
    let entries = StructArray::new(
        vec![
            Arc::new(Field::new("key", DataType::Int32, false)),
            field(DataType::Utf8),
        ]
        .into(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
        ],
        None,
    );
    let entry_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    check(
        (Arc::new(MapArray::new(
            entry_field,
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 3])),
            entries,
            None,
            true,
        )) as ArrayRef)
            .slice(1, 1),
    );
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        let fields =
            UnionFields::try_new([127], [Field::new("original", DataType::Utf8, true)]).unwrap();
        let offsets = (mode == UnionMode::Dense).then(|| ScalarBuffer::from(vec![0, 1, 2]));
        let array = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![127, 127, 127]),
            offsets,
            vec![Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some("c"),
            ]))],
        )
        .unwrap();
        check((Arc::new(array) as ArrayRef).slice(1, 2));
    }
    let original_field = Arc::new(Field::new("nominal", DataType::Utf8, true).with_metadata(
        std::collections::HashMap::<String, String>::from([(
            String::from("key"),
            String::from("independent original metadata"),
        )]),
    ));
    let original_count = Arc::strong_count(&original_field);
    let array: ArrayRef = Arc::new(StructArray::new(
        vec![original_field.clone()].into(),
        vec![Arc::new(StringArray::from(vec!["a", "b", "c"]))],
        None,
    ));
    check(array.slice(1, 1));
    drop(array);
    assert_eq!(Arc::strong_count(&original_field), original_count);
}
#[test]
fn source_custody_resources_primitive_requests_have_a_source_independent_closed_expectation() {
    use arrow_data::BufferSpec;
    let array: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let control = Control::default();
    let mut work = EvaluationCheckpoints::new(&control);
    let facts = PreparedSourceCustody::<()>::prepare(&array, &mut work)
        .unwrap()
        .request_facts();
    // Three Vec<Buffer> tables (T, W, D), two validation tables, one
    // custodian Arc (the actual Buffer plus one shared-owner pointer), Bytes
    // metadata and primitive rebox payload. Derive the closed payload layout
    // from those source fields, independently of the production pricing API.
    let custodian = Layout::new::<Buffer>()
        .extend(Layout::new::<usize>())
        .unwrap()
        .0
        .pad_to_align();
    let expected = 3 * size_of::<Buffer>()
        + 2 * size_of::<BufferSpec>()
        + custodian.size()
        + 5 * size_of::<usize>()
        + size_of::<Int64Array>();
    assert_eq!(facts.global().bytes(), expected);
    assert_eq!(facts.global().requests(), 8);
    assert_eq!(facts.global_peak_upper(), expected);
    assert_eq!(facts.global_retained_upper(), expected);
}
