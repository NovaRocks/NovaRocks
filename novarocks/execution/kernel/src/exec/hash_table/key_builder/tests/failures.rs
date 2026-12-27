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

use super::super::*;
use crate::runtime::layout_probe::LayoutProbe;
use arrow::datatypes::{Field, Fields};
use novarocks_failure_types::{FailureClass, FailureProjection, RepresentationBoundary};

#[test]
fn canonical_complex_key_rejects_before_allocating_bytes() {
    let fields = Fields::from(vec![Arc::new(Field::new("payload", DataType::Utf8, false))]);
    let array = Arc::new(StructArray::new(
        fields,
        vec![Arc::new(StringArray::from(vec![
            "a payload too large for one byte",
        ]))],
        None,
    )) as ArrayRef;
    let tracker = LayoutProbe::new("canonical-key-limit");
    tracker.reject_above(1);

    let error =
        encode_group_key_row_tracked(&array, 0, AggregateAllocator::new(Arc::clone(&tracker)))
            .expect_err("canonical bytes must be rejected before allocation");

    assert_eq!(error.failure_fact().class(), FailureClass::Resource);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn one_key_component_extent_is_distinct_from_a_row_batch_prefix() {
    assert_eq!(group_key_component_len(0, "empty").unwrap(), 0);
    assert_eq!(
        group_key_component_len(u32::MAX as usize, "largest").unwrap(),
        u32::MAX
    );
    if usize::BITS > 32 {
        let required = (u64::from(u32::MAX) + 1) as usize;
        let failure =
            group_key_component_len(required, "ResourceExhausted numeric overflow").unwrap_err();
        let fact = failure.failure_fact();
        assert_eq!(fact.class(), FailureClass::Representation);
        assert_eq!(fact.reason().code(), 366);
        let extent = fact.representation().unwrap();
        assert_eq!(extent.boundary, RepresentationBoundary::MinimumUnit);
        assert_eq!(extent.required, Some(u64::from(u32::MAX) + 1));
        assert_eq!(extent.extent_limit, Some(u64::from(u32::MAX)));
        let crate::runtime::task::ExecutionFailureCause::Domain(cause) = failure.cause() else {
            panic!("expected original encoding source")
        };
        let cause = cause.downcast_ref::<GroupKeyComponentExtent>().unwrap();
        assert!(
            std::error::Error::source(cause)
                .unwrap()
                .is::<std::num::TryFromIntError>()
        );
    }
}

#[test]
fn malformed_utf8_keeps_its_error_without_retaining_the_input_owner() {
    let bytes = Arc::new(vec![8, 1, 0, 0, 0, 0xff]);
    let weak = Arc::downgrade(&bytes);
    let failure = decode_group_key_rows(&DataType::Utf8, &[Some(bytes.as_slice())]).unwrap_err();
    drop(bytes);
    assert!(weak.upgrade().is_none());
    assert_eq!(failure.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(failure.failure_fact().reason().code(), 374);
    let crate::runtime::task::ExecutionFailureCause::Domain(cause) = failure.cause() else {
        panic!("expected canonical decoder source")
    };
    let source = cause.downcast_ref::<GroupKeyDecodeFailure>().unwrap();
    assert_eq!(
        std::error::Error::source(source)
            .unwrap()
            .downcast_ref::<std::str::Utf8Error>()
            .unwrap()
            .valid_up_to(),
        0
    );
}

#[test]
fn malformed_nonnullable_canonical_children_return_arrow_causes() {
    let item = Arc::new(Field::new("item", DataType::Int64, false));
    let fields: arrow::datatypes::Fields = vec![item.clone()].into();
    let entries = Arc::new(Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Int64, false),
                Field::new("value", DataType::Int64, true),
            ]
            .into(),
        ),
        false,
    ));
    for (ty, bytes) in [
        (DataType::List(item), vec![16, 1, 0, 0, 0, 0]),
        (DataType::Struct(fields), vec![17, 1, 0, 0, 0, 0]),
        (DataType::Map(entries, false), vec![18, 1, 0, 0, 0, 0, 0]),
    ] {
        let failure = decode_group_key_rows(&ty, &[Some(bytes.as_slice())]).unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(failure.failure_fact().reason().code(), 373);
        let crate::runtime::task::ExecutionFailureCause::Domain(cause) = failure.cause() else {
            panic!("expected exact Arrow construction source")
        };
        let source = cause.downcast_ref::<GroupKeyDecodeFailure>().unwrap();
        assert!(
            std::error::Error::source(source)
                .unwrap()
                .is::<arrow::error::ArrowError>()
        );
    }
}

#[test]
fn output_offset_extent_distinguishes_one_value_from_an_output_batch() {
    if usize::BITS <= 32 {
        return;
    }
    let limit = i32::MAX as usize;
    for (lengths, boundary, required) in [
        (
            vec![limit + 1],
            RepresentationBoundary::MinimumUnit,
            (limit + 1) as u64,
        ),
        (
            vec![limit / 2 + 1, limit / 2 + 1],
            RepresentationBoundary::SingleOutput,
            (limit + 1) as u64,
        ),
    ] {
        for kind in [
            GroupKeyOutputKind::Utf8,
            GroupKeyOutputKind::Binary,
            GroupKeyOutputKind::List,
            GroupKeyOutputKind::Map,
        ] {
            let mut tally = GroupKeyOutputTally::default();
            for length in &lengths {
                tally.add(*length).unwrap();
            }
            let failure = tally.finish(kind).unwrap_err();
            let fact = failure.failure_fact();
            assert_eq!(fact.class(), FailureClass::Representation);
            assert_eq!(fact.reason().code(), 375);
            let extent = fact.representation().unwrap();
            assert_eq!(extent.boundary, boundary);
            assert_eq!(extent.required, Some(required));
            assert_eq!(extent.extent_limit, Some(i32::MAX as u64));
        }
    }
}
