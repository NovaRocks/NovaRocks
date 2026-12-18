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

//! Observe unavailable request tables and the internal resource stage in the existing Decode scope.

use crate::testkit::borrowed_package::{
    BorrowedControl, CAUSES, construct, every_prefix, finished, parameter_input,
};
use crate::testkit::package::{
    Control, assert_no_constant_package_equal, package_admission, package_input,
};
use crate::testkit::plan::{literal_fragment, ty};
use crate::*;
use arrow_schema::DataType;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, ControlResourceCounter,
};
use std::sync::Arc;

use super::package_window_fragment;
use std::alloc::Layout;
#[test]
fn borrowed_package_keeps_original_requests_constants_and_pruning_error_order() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let input = parameter_input(1, &mut fixture_constants);
    let request_input = package_input(package_window_fragment(), &mut fixture_constants);
    let definition = *request_input
        .fragment
        .call_requests()
        .entries()
        .keys()
        .next()
        .unwrap();
    let mut parts = request_input.fragment.into_parts();
    // A deliberate malformed source, never a substitute for mandatory facts.
    parts.call_requests = crate::FragmentCallRequests::unpublished_empty(parts.id);
    let mut missing = package_input(Fragment::from(parts), &mut fixture_constants);
    every_prefix(
        &missing,
        Err(FragmentPackageError::Requests(
            crate::CallRequestError::MissingDefinition(definition),
        )),
    );
    let mut pruning = input.clone();
    pruning.pruning =
        FrozenFragmentPruning::try_new(FragmentId::new(82), Vec::new(), &Control).unwrap();
    every_prefix(
        &pruning,
        Err(FragmentPackageError::Pruning(
            crate::FrozenPruningError::WrongFragment,
        )),
    );
    let mut unused = input.clone();
    let array = arrow_array::Int64Array::from(vec![7, 9]);
    let value_type = ty(DataType::Int64, false);
    let pool = crate::ConstantPool::try_new(
        Arc::new(value_type.try_to_field("original").unwrap()),
        value_type,
        arrow_array::Array::to_data(&array),
        crate::testkit::constant_fixture::policy(),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap();
    unused
        .constants
        .insert(crate::ConstantPoolId::new(u32::MAX), pool)
        .unwrap();
    every_prefix(
        &unused,
        Err(FragmentPackageError::Constant(
            crate::ConstantReferenceError::UnusedPools,
        )),
    );
    // Requests precede Constants even when the original input has both faults.
    missing.constants = unused.constants;
    every_prefix(
        &missing,
        Err(FragmentPackageError::Requests(
            crate::CallRequestError::MissingDefinition(definition),
        )),
    );
}

#[test]
fn borrowed_package_resource_stage_visits_original_fragment_types_on_decode_scope() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, _) = literal_fragment(
        FragmentId::new(982),
        FragmentSink::Noop,
        false,
        &mut fixture_constants,
    );
    let input = package_input(fragment, &mut fixture_constants);
    let control = BorrowedControl::new(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let mut resources = ControlResourceCounter::default();
    let mut snapshots = Vec::new();
    let result = crate::validation::validate_package_in(
        &input,
        PlanLimits::FROZEN,
        0,
        package_admission().source_retained_bytes,
        &mut resources,
        &mut |facts| {
            snapshots.push(*facts);
            Ok(())
        },
        &mut work,
    );
    finished(work, result).unwrap();
    // This actual Values fragment owns one ValueDef and one expression with
    // the same primitive type. Both original occurrences must be visited;
    // sharing that type cannot eliminate either carrier or logical law.
    for (index, snapshot) in snapshots[..4].iter().enumerate() {
        assert_eq!(snapshot.allocation_requests_upper_bound, 0);
        assert_eq!(snapshot.allocation_request_bytes_upper_bound, 0);
        assert_eq!(snapshot.cumulative_work_upper_bound, index + 1);
    }
    assert_no_constant_package_equal(
        &construct(&input, &BorrowedControl::new(None)).unwrap(),
        &FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap(),
    );
    every_prefix(&input, Ok(()));
}

#[test]
fn borrowed_package_fragment_type_visit_preserves_pending_control_refusal() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, _) = literal_fragment(
        FragmentId::new(983),
        FragmentSink::Noop,
        false,
        &mut fixture_constants,
    );
    let input = package_input(fragment, &mut fixture_constants);
    let spelling = "q".repeat(255);
    let baseline = BorrowedControl::new(None);
    let mut before = CompileCheckpoints::try_new(&baseline, CompilePhase::Decode).unwrap();
    novarocks_scalar_types::owned_resources::copy::copy_string::<CompileControlError>(
        &spelling,
        &mut before,
    )
    .unwrap();
    let original_prefix = baseline.trace();
    // Real character copies left exactly 255 completed units pending. No
    // synthetic step loop or scope reset manufactures this control window.
    for cause in CAUSES {
        let control = BorrowedControl::new(Some((original_prefix.len(), cause.clone())));
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let mut resources = ControlResourceCounter::default();
        resources
            .layout(Layout::array::<u8>(spelling.len()).unwrap(), 1)
            .unwrap();
        resources.work(spelling.len()).unwrap();
        let copied = novarocks_scalar_types::owned_resources::copy::copy_string::<
            CompileControlError,
        >(&spelling, &mut work)
        .unwrap();
        assert_eq!(copied, spelling);
        assert_eq!(control.trace(), original_prefix);
        let result = crate::validation::validate_package_in(
            &input,
            PlanLimits::FROZEN,
            0,
            package_admission().source_retained_bytes,
            &mut resources,
            &mut |facts| {
                if facts.allocation_requests_upper_bound > 1 {
                    Err(CompileControlError::ResourceExhausted)
                } else {
                    Ok(())
                }
            },
            &mut work,
        );
        assert_eq!(result, Err(FragmentPackageError::Control(cause)));
        let mut expected = original_prefix.clone();
        expected.push((CompilePhase::Decode, 256));
        assert_eq!(control.trace(), expected);
    }
}
