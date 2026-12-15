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

//! Exercise actual format limits without materializing gigabyte columns.

use super::super::super::bytes::check_child_append;
use super::{ByteLayout, DataType, KernelFailure, check_span};
use arrow_schema::Field;
use novarocks_failure_types::{
    FailureClass, FailureProjection,
    RepresentationBoundary::{self, MinimumUnit, SingleOutput},
};
use std::sync::Arc;

fn assert_limit(failure: KernelFailure, layout: u16, boundary: RepresentationBoundary) {
    let fact = failure.failure_fact();
    assert_eq!(fact.class(), FailureClass::Representation);
    assert_eq!(fact.resource(), None);
    let detail = fact.representation().unwrap();
    assert_eq!(detail.layout.code.get(), layout);
    assert_eq!(detail.boundary, boundary);
    assert_eq!(detail.required, Some(i32::MAX as u64 + 1));
    assert_eq!(detail.extent_limit, Some(i32::MAX as u64));
    assert_eq!(detail.representable_prefix, None);
}

#[test]
fn list_and_map_keep_the_original_append_units() {
    let field = Arc::new(Field::new_list_field(DataType::Int32, false));
    let limit = i32::MAX as usize;
    for (ty, code) in [
        (DataType::List(field.clone()), 63),
        (DataType::Map(field.clone(), false), 64),
    ] {
        assert_limit(
            check_span(&ty, 0, limit + 1).unwrap_err(),
            code,
            MinimumUnit,
        );
        check_span(&ty, 0, limit).unwrap();
        check_span(&ty, limit, 0).unwrap();
        assert_limit(check_span(&ty, limit, 1).unwrap_err(), code, SingleOutput);
    }
    check_span(&DataType::LargeList(field), limit, 1).unwrap();
}

#[test]
fn byte_fragments_accumulate_in_one_uncommitted_value() {
    let limit = i32::MAX as usize;
    for (layout, code) in [(ByteLayout::Utf8, 60), (ByteLayout::Binary, 61)] {
        let committed = check_child_append(layout, 0, limit).unwrap();
        assert_eq!(committed, limit);
        assert_limit(
            check_child_append(layout, 0, limit + 1).unwrap_err(),
            code,
            MinimumUnit,
        );
        assert_limit(
            check_child_append(layout, committed, 1).unwrap_err(),
            code,
            SingleOutput,
        );
    }
}

#[test]
fn view_extent_propagates_the_value_array_representation() {
    for layout in [ByteLayout::Utf8View, ByteLayout::BinaryView] {
        check_child_append(layout, 0, i32::MAX as usize).unwrap();
        let failure = check_child_append(layout, 0, i32::MAX as usize + 1).unwrap_err();
        let fact = failure.failure_fact();
        assert_eq!(fact.class(), FailureClass::Representation);
        let detail = fact.representation().unwrap();
        assert_eq!(detail.boundary, MinimumUnit);
        assert_eq!(detail.extent_limit, Some(i32::MAX as u64));
        assert_eq!(detail.required, Some(i32::MAX as u64 + 1));
    }
}
