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

//! Inspect private layout identities for physical, format and backing errors.
use super::*;

#[test]
fn copy_extent_producer_distinguishes_physical_backing_and_arrow_formats() {
    let source = std::alloc::Layout::array::<u64>(usize::MAX).unwrap_err();
    let error = CopyError::layout::<u64>(usize::MAX, source);
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Representation);
    assert!(fact.resource().is_none());
    let extent = fact.representation().unwrap();
    assert_eq!(extent.required, None, "the actual byte extent exceeds u64");
    assert_eq!(extent.extent_limit, Some(isize::MAX as u64));
    assert_eq!(extent.boundary, RepresentationBoundary::SingleOutput);
    assert_eq!(extent.representable_prefix, None);
    let arithmetic = CopyError::arithmetic(None).failure_fact();
    assert_eq!(arithmetic.class(), FailureClass::Resource);
    assert!(
        arithmetic.representation().is_none(),
        "opaque accounting arithmetic proves no physical format boundary"
    );
    assert!(
        error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<std::alloc::LayoutError>()
    );
    let error = crate::selected_copy::byte_interleave_payload_extent(i32::MAX as usize + 1, false)
        .unwrap_err();
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Representation);
    assert_eq!(
        fact.representation().unwrap().required,
        Some(i32::MAX as u64 + 1)
    );
    assert_eq!(
        fact.representation().unwrap().extent_limit,
        Some(i32::MAX as u64)
    );
    assert_eq!(
        fact.representation().unwrap().layout.code.get(),
        CopyLayout::Byte32 as u16
    );
    assert_eq!(fact.resource(), None);
    let error =
        crate::selected_copy::limit(i16::MAX as usize + 1, i16::MAX as usize, CopyLayout::RunEnd)
            .unwrap_err();
    assert_eq!(error.failure_fact().class(), FailureClass::Representation);
    assert_eq!(
        error
            .failure_fact()
            .representation()
            .unwrap()
            .layout
            .code
            .get(),
        CopyLayout::RunEnd as u16
    );
}
