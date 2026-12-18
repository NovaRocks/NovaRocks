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

//! Observe cumulative resource counters and charges for function identities.

use super::super::*;

#[test]
fn function_and_aggregate_identity_bytes_are_accounted() {
    let function = BoundFunction {
        legacy_metadata: Some(crate::LegacyBindingMetadata {
            semantic_parameters: Box::default(),
            volatility: novarocks_scalar_types::FunctionVolatility::Immutable,
            argument_evaluation: novarocks_scalar_types::FunctionArgumentEvaluation::Eager,
            failure_behavior: novarocks_scalar_types::FunctionFailureBehavior::Propagate,
            intrinsic_row_error: novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
        }),
        function_id: novarocks_scalar_types::FunctionId::try_new("f".repeat(1024)).unwrap(),
        overload: novarocks_scalar_types::FunctionOverloadId::try_new("o".repeat(1024)).unwrap(),
        kind: crate::FunctionKind::Aggregate,
        argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::default()),
        result_type: ValueType::new(DataType::Int64, false),
    };
    let binding = AggregateBinding {
        function,
        phase: crate::AggregatePhase::Single,
        logical_argument_count: 0,
        merge_state: Some(crate::AggregateMergeBinding {
            state_interpretation: None,
            state_argument_contract:
                novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
            intermediate_type: ValueType::new(DataType::Int64, false),
            state_format: novarocks_scalar_types::AggregateStateFormatId::try_new("s".repeat(1024))
                .unwrap(),
        }),
    };
    let mut usage = ResourceUsage::limited(MAX_FRAGMENT_DYNAMIC_ITEMS, MAX_FRAGMENT_DYNAMIC_BYTES);
    let mut errors = ValidationContext::new();

    add_aggregate_binding_usage(&binding, "binding", &mut usage, &mut errors);

    assert!(errors.is_empty());
    assert_eq!(usage.bytes, 3 * 1024);
}

#[test]
fn cumulative_resource_limits_fail_closed_without_large_allocations() {
    let mut errors = ValidationContext::new();
    validate_usage(
        "fragment.resources",
        ResourceUsage {
            items: MAX_FRAGMENT_DYNAMIC_ITEMS + 1,
            bytes: MAX_FRAGMENT_DYNAMIC_BYTES + 1,
            max_items: MAX_FRAGMENT_DYNAMIC_ITEMS,
            max_bytes: MAX_FRAGMENT_DYNAMIC_BYTES,
        },
        MAX_FRAGMENT_DYNAMIC_ITEMS,
        MAX_FRAGMENT_DYNAMIC_BYTES,
        &mut errors,
    );
    assert_eq!(errors.len(), 2);
    assert!(errors[0].message().contains("dynamic items"));
    assert!(errors[1].message().contains("dynamic bytes"));
}
