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

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray};
use arrow_schema::DataType;
use novarocks_functions::{
    FunctionValueType, FunctionVolatility, PreparedPureKernel, ScalarEvaluationInstance, Selection,
    authoring::FunctionInstanceState,
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::ValueLogicalType;

fn valid_v4(array: &dyn Array, row: usize) -> bool {
    let values = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    let bytes = values.value(row);
    !values.is_null(row) && bytes.len() == 16 && bytes[6] >> 4 == 4 && bytes[8] >> 6 == 2
}

fn call() -> CallCase<'static> {
    CallCase::scalar(
        "uuid",
        super::installed_catalogue(),
        CallBinding::User("uuid"),
        &[],
    )
}

#[test]
fn uuid_selected_v4_values_keep_the_uuid_domain() {
    let ty = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::Uuid,
    )
    .unwrap();
    let expected: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter([[0; 16]; 5].into_iter()).unwrap());
    let rows = vec![ExpectedRow::Value; 5];
    let mut case = ScalarCase::new(call(), 5, &[], &ty, Some(&expected), &rows);
    case.compare_values = Some(|actual, row, _, _| valid_v4(actual, row));
    case.additional_selection = Some(&[1, 4]);
    check_scalar(&case).unwrap();
}

#[test]
fn fresh_and_frozen_instances_generate_v4_values_across_batches() {
    let call = call();
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let effects = fresh.call_contract().effects();
    assert_eq!(effects.value_stability, FunctionVolatility::Volatile);
    assert_eq!(
        effects.instance_state,
        FunctionInstanceState::ScalarInstance
    );
    assert!(effects.observable_effects.rng_sampling);
    let frozen = call.prepare_frozen(&bound, effects, &control).unwrap();
    for prepared in [fresh, frozen] {
        let PreparedPureKernel::Scalar(kernel) = prepared.into_prepared() else {
            panic!("expected UUID scalar")
        };
        let host = Arc::new(CountingAllocator::new(usize::MAX));
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        assert!(!instance.permits_selected_row_reuse());
        assert!(!instance.supports_scalar_broadcast(0));
        for selection in [
            Selection::all(0),
            Selection::all(8),
            Selection::try_sparse(8, &[1, 4, 7]).unwrap(),
            Selection::all(8),
        ] {
            let output = instance
                .evaluate(selection, &[], &EvaluationRecorder::new(false, None))
                .unwrap();
            assert_eq!(output.values().len(), selection.len());
            assert!(output.errors().is_empty());
            for row in 0..selection.len() {
                assert!(valid_v4(output.values().as_ref(), row));
            }
        }
        drop(instance);
        assert_eq!(host.outstanding(), 0);
    }
}

#[test]
fn fixed_uuid_preflight_checks_real_capacity_and_preserves_the_instance_on_refusal() {
    use novarocks_functions::{
        KernelFailure, ScalarResourceError, opaque_memory::OpaqueAllocationHost,
    };

    let kernel = super::prepare(&call());
    let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(kernel, None).unwrap();
    let profile = instance.invocation_resource_profile().unwrap();
    #[cfg(target_pointer_width = "64")]
    assert!(
        profile
            .requests_for(Selection::all(134_217_728), &[])
            .unwrap()
            .bytes()
            > i32::MAX as usize
    );
    assert_eq!(
        profile.requests_for(Selection::all(usize::MAX), &[]),
        Err(ScalarResourceError::Arithmetic)
    );

    let rows = Selection::try_sparse(5, &[1, 3, 4]).unwrap();
    let bytes = profile.requests_for(rows, &[]).unwrap().bytes();
    assert!(bytes > rows.len() * 16);
    let host = CountingAllocator::new(bytes);
    host.reserve_opaque(1).unwrap();
    assert!(matches!(
        host.reserve_opaque(bytes),
        Err(KernelFailure::ResourceExhausted)
    ));
    host.release_opaque(1);
    host.reserve_opaque(bytes).unwrap();
    let values = instance
        .evaluate(rows, &[], &EvaluationRecorder::new(false, None))
        .unwrap();
    assert!(values.errors().is_empty());
    assert!((0..rows.len()).all(|row| valid_v4(values.values().as_ref(), row)));
    drop(values);
    host.release_opaque(bytes);
    assert_eq!(host.outstanding(), 0);
}
