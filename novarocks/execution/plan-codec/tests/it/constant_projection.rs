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

use arrow::array::{
    ArrayRef, DictionaryArray, FixedSizeListArray, Int8Array, Int32Array, StringArray,
};
use arrow::datatypes::{DataType, Field, Int8Type};
use novarocks_physical_plan::ConstantPoolId;
use novarocks_plan_codec::host_projection_v2::{AdmissionRefusal, ProjectionFailure};
use novarocks_plan_codec::physical_constant_v2::{
    PhysicalConstantCodecError, prepare_constant_record_write_in,
    prepare_constant_record_write_with_host_in,
};
use novarocks_plan_codec_testkit::Control;
use novarocks_plan_codec_testkit::constant::{fixtures, limits, pool, source, workflow};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, ValueLogicalType,
};
use std::convert::Infallible;
use std::sync::Arc;

#[test]
fn sql_dependency_constant_host_abort_all_three_compile_causes_keep_no_failure_footer() {
    for pool in [fixtures().remove(0), fixtures().remove(2)] {
        let success = Control::new(None);
        workflow(&pool, &success, &mut |_, _| {
            Ok::<_, AdmissionRefusal<Infallible>>(())
        })
        .unwrap();
        let count = success.checkpoint_count();
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for at in 1..=count {
                let control = Control::new(Some((at, cause.clone())));
                let error = workflow(&pool, &control, &mut |_, _| {
                    Ok::<_, AdmissionRefusal<Infallible>>(())
                })
                .err()
                .unwrap();
                assert!(
                    matches!(error,ProjectionFailure::Codec(PhysicalConstantCodecError::Control(actual)) if actual==cause)
                );
                assert_eq!(control.checkpoint_count(), at);
            }
        }
    }
}
#[test]
fn sql_dependency_constant_host_abort_different_original_control_refuses_before_host() {
    let pool = fixtures().remove(2);
    let original = Control::new(None);
    let other = Control::new(None);
    let mut work = CompileCheckpoints::try_new(&original, CompilePhase::Encode).unwrap();
    let token = prepare_constant_record_write_with_host_in(
        ConstantPoolId::new(0),
        0,
        0,
        &pool,
        source(&pool),
        limits(),
        &mut |_| Ok::<_, AdmissionRefusal<Infallible>>(()),
        &mut work,
    )
    .unwrap();
    let mut other_work = CompileCheckpoints::try_new(&other, CompilePhase::Encode).unwrap();
    let mut calls = 0;
    let error = token
        .emit_with_host_in(
            &mut |_| {
                calls += 1;
                Ok::<_, AdmissionRefusal<Infallible>>(())
            },
            &mut other_work,
        )
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "constant record caller work has a different original control"
    );
    assert_eq!(calls, 0);
    assert_eq!(other.checkpoint_count(), 1);
}

#[test]
fn sql_dependency_constant_host_abort_explicit_unsupported_profiles_keep_old_codec_error() {
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![0i8, 1]),
            Arc::new(StringArray::from(vec!["a", "b"])),
        )
        .unwrap(),
    );
    let fixed: ArrayRef = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        1,
        Arc::new(Int32Array::from(vec![1, 2])),
        None,
    ));
    for array in [dictionary, fixed] {
        let pool = pool(array, ValueLogicalType::Physical);
        let control = Control::new(None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let old = prepare_constant_record_write_in(
            ConstantPoolId::new(0),
            0,
            0,
            &pool,
            source(&pool),
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .err()
        .unwrap();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let new = prepare_constant_record_write_with_host_in(
            ConstantPoolId::new(0),
            0,
            0,
            &pool,
            source(&pool),
            limits(),
            &mut |_| Ok::<_, AdmissionRefusal<Infallible>>(()),
            &mut work,
        )
        .err()
        .unwrap();
        assert_eq!(new.to_string(), old.to_string());
        assert!(matches!(
            new,
            ProjectionFailure::Codec(PhysicalConstantCodecError::Type(_))
        ));
    }
}
