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

//! Assert the internal reason in addition to the public failure class.
use super::*;
use crate::PhysicalEncodeError;
use novarocks_failure_types::FailureEvidence;
use novarocks_scalar_types::CompileControlError;
use std::error::Error;

#[test]
fn nested_control_is_only_an_observation_and_shape_ignores_text() {
    let error = FlatReaderError::Projection(FlatPoolResourceError::Shape(TypeCodecError::Control(
        CompileControlError::Cancelled,
    )));
    assert_eq!(
        error.failure_fact(),
        CompileControlError::Cancelled.failure_fact()
    );
    assert_eq!(
        error.failure_fact().evidence(),
        FailureEvidence::StopObservation
    );
    assert!(
        error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<CompileControlError>()
    );
    for detail in ["cancelled", "memory exhausted", "numeric overflow"] {
        let shape = TypeCodecError::InvalidShape(detail);
        assert_eq!(shape.failure_fact().class(), FailureClass::Data);
        assert_eq!(
            shape.failure_fact().reason().domain(),
            domain::PLAN_CODEC.get()
        );
        assert_eq!(
            shape.failure_fact().reason().code(),
            CodecReason::TypeShape as u16
        );
    }
}

#[test]
fn compiled_capability_class_is_nominal_and_does_not_read_diagnostics() {
    let unsupported = PhysicalEncodeError::UnsupportedCapability("ordinary diagnostic".into());
    let invalid = PhysicalEncodeError::Invalid("unsupported resource exhausted".into());
    assert_eq!(
        unsupported.failure_fact(),
        FailureFact::new(
            FailureClass::Unsupported,
            FailureReason::new(domain::PLAN_CODEC, NonZeroU16::new(40).unwrap()),
        )
    );
    assert_eq!(
        invalid.failure_fact(),
        CodecReason::EncodeInvalid.fact(FailureClass::Invariant)
    );
}
