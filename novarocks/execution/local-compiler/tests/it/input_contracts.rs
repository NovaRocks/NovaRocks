// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Pre-compiler input checks retained at their original package boundary.

use crate::fragment_fixture::rng_subset;
use arrow_schema::DataType;
use novarocks_functions::{FunctionBindingRequest, FunctionId, FunctionKind, FunctionOverloadId};
use novarocks_local_compiler::testkit::project::*;
use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
use std::sync::Arc;

#[test]
fn metadata_static_selection_checks_exact_identity_overload_and_kind_without_effects() {
    let functions = rng_subset();
    let request = FunctionBindingRequest {
        arguments: &[],
        logical_argument_count: 0,
        expected_result_type: None,
    };
    let bound = functions
        .metadata()
        .resolve_bound_user("rand", FunctionKind::Scalar, request, &FixtureControl)
        .unwrap();
    // No effect context, environment, preparation options or executable token
    // is used: static author checks must also work for TypeOnly definitions.
    functions
        .metadata()
        .validate_frozen_selection(
            &bound.function_id,
            bound.kind,
            &bound.selected,
            request,
            &FixtureControl,
        )
        .unwrap();
    let missing = FunctionId::try_new("fixture.uninstalled.scalar/zero/v1").unwrap();
    assert!(matches!(
        functions.metadata().validate_frozen_selection(
            &missing,
            bound.kind,
            &bound.selected,
            request,
            &FixtureControl,
        ),
        Err(novarocks_functions::FunctionBindingError::UnknownFunction)
    ));
    let mut wrong_overload = bound.selected.clone();
    wrong_overload.overload =
        FunctionOverloadId::try_new("fixture.uninstalled.overload/zero/v1").unwrap();
    assert!(
        functions
            .metadata()
            .validate_frozen_selection(
                &bound.function_id,
                bound.kind,
                &wrong_overload,
                request,
                &FixtureControl,
            )
            .is_err()
    );
    assert!(
        functions
            .metadata()
            .validate_frozen_selection(
                &bound.function_id,
                FunctionKind::Aggregate,
                &bound.selected,
                request,
                &FixtureControl,
            )
            .is_err()
    );
}
#[test]
fn values_empty_malformed_map_refuses_before_arrow_constructor() {
    assert!(
        FunctionValueType::try_from_legacy_declared_projection(
            DataType::Map(
                Arc::new(arrow_schema::Field::new("entries", DataType::Int64, false)),
                false
            ),
            true,
            ValueLogicalType::Physical,
        )
        .is_err()
    );
}
