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

//! The private graph depth determines the decoder error payload for an empty package.

use super::{FragmentDecodeResourceModel, ResourceCursorStatus, allocation, testkit::limits};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

mod completion;
mod schema;

struct DecodeControl;
impl PureCompileControl for DecodeControl {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}

#[test]
fn actual_generated_root_depth_and_empty_input_have_explicit_allocation_domains() {
    let model = FragmentDecodeResourceModel::try_new(&DecodeControl).unwrap();
    // FragmentPackage -> FrozenReadScan -> ConnectorScanFacts -> ScanPredicate
    // -> ScanTupleDomain -> ScanColumnDomains -> ScanColumnDomain -> Domain
    // -> ValueSet -> Range -> Bound -> Value -> TemporalPredicateValue
    // -> TemporalType -> IntervalQualifier.
    let expected_depth = 15;
    assert_eq!(model.max_message_depth, expected_depth);
    let result = model.preflight(&[], limits(), &DecodeControl).unwrap();
    assert_eq!(result.status, ResourceCursorStatus::Complete);
    assert_eq!(result.usage.input_bytes, 0);
    assert_eq!(result.usage.message_occurrences, 1);
    assert_eq!(result.usage.field_occurrences, 0);
    assert_eq!(
        result.usage.root_inline_bytes,
        std::mem::size_of::<novarocks_proto::physical_package_v2::FragmentPackage>()
    );
    assert_eq!(
        result.usage.error_requested_heap_bytes_upper,
        allocation::error_heap(expected_depth).unwrap()
    );
    assert!(
        result.usage.cumulative_requested_heap_bytes_upper
            >= result.usage.error_requested_heap_bytes_upper
    );
    assert!(result.usage.copied_bytes_upper >= result.usage.error_requested_heap_bytes_upper);
    assert!(
        result.usage.initialization_bytes_upper >= result.usage.error_requested_heap_bytes_upper
    );
}
