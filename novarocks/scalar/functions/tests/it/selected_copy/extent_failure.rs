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

use novarocks_failure_types::{FailureClass, FailureProjection, RepresentationBoundary};
use novarocks_functions::KernelFailure;
use novarocks_functions::selected_copy::{CopyError, fixed_interleave_extent, preflight_broadcast};

#[test]
fn copy_extent_metadata_failure_drops_original_nested_type_and_keeps_control_identity() {
    use std::sync::Arc;
    let field = Arc::new(arrow_schema::Field::new(
        "x".repeat(1025),
        arrow_schema::DataType::Int64,
        true,
    ));
    let weak = Arc::downgrade(&field);
    let ty = arrow_schema::DataType::FixedSizeList(field, 1);
    let error = fixed_interleave_extent(&ty, 0).unwrap_err();
    assert!(matches!(&error, CopyError::Unsupported(_)));
    drop(ty);
    assert!(weak.upgrade().is_none());
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
    assert!(error.to_string().len() <= novarocks_failure_types::DIAGNOSTIC_MAX_BYTES);
    let error = CopyError::Invalid("cancelled resource exhausted numeric overflow");
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
    let original = KernelFailure::Cancelled;
    assert_eq!(CopyError::Control(original.clone()).into_kernel(), original);
}
#[test]
fn copy_extent_actual_broadcast_keeps_exact_format_fact_without_allocating_the_output() {
    let source = arrow_array::StringArray::from(vec![Some("xy")]);
    let error = preflight_broadcast(&source, 0, i32::MAX as usize, |_| Ok(())).unwrap_err();
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Representation);
    assert_eq!(
        fact.representation().unwrap().required,
        Some(i32::MAX as u64 * 2)
    );
    assert_eq!(
        fact.representation().unwrap().boundary,
        RepresentationBoundary::SingleOutput
    );
    assert_eq!(fact.resource(), None);
    assert_eq!(
        fact.representation().unwrap().extent_limit,
        Some(i32::MAX as u64)
    );
    assert_eq!(fact.representation().unwrap().representable_prefix, None);
}
