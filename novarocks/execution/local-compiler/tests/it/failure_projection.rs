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

//! Failure classes, reasons and original sources as observed by compiler callers.
use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
use novarocks_functions::ConstantError;
use novarocks_local_compiler::{FragmentCompileError, FragmentCreationError};
use novarocks_scalar_types::{CompileControlError, owned_resources::layout::LayoutResourceError};
use std::error::Error;

#[test]
fn existential_owner_keeps_original_geometry_and_does_not_classify_phase_text() {
    let source = LayoutResourceError::SourceModel;
    let error = FragmentCompileError::Owner {
        phase: "resource exhausted",
        error: SharedFailureCause::new(source),
    };
    assert_eq!(error.failure_fact(), source.failure_fact());
    assert!(
        error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<LayoutResourceError>()
    );
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
}
#[test]
fn creator_resource_and_control_keep_their_original_domain_facts() {
    let creator: FragmentCreationError<LayoutResourceError> =
        FragmentCreationError::Creator(LayoutResourceError::Arithmetic);
    let resource: FragmentCreationError<LayoutResourceError> =
        FragmentCreationError::Resource(LayoutResourceError::SourceModel);
    let stopped: FragmentCreationError<LayoutResourceError> =
        FragmentCreationError::Control(CompileControlError::Cancelled);
    assert_eq!(
        creator.failure_fact(),
        LayoutResourceError::Arithmetic.failure_fact()
    );
    assert_eq!(
        resource.failure_fact(),
        LayoutResourceError::SourceModel.failure_fact()
    );
    assert!(resource.source().unwrap().is::<LayoutResourceError>());
    assert_eq!(
        stopped.failure_fact(),
        CompileControlError::Cancelled.failure_fact()
    );
}

#[test]
fn values_parameter_and_constant_refusals_keep_the_actual_author_source() {
    let parameters = novarocks_scalar_types::validate_arrow_carrier_parameters_observed::<
        ConstantError,
    >(&arrow_schema::DataType::FixedSizeBinary(-1), || Ok(()))
    .unwrap_err();
    for original in [
        parameters,
        ConstantError::Limit("original admitted constant extent"),
    ] {
        let expected = original.failure_fact();
        let compiled = FragmentCompileError::from(original);
        assert_eq!(compiled.failure_fact(), expected);
        let original = compiled
            .source()
            .unwrap()
            .source()
            .unwrap()
            .downcast_ref::<ConstantError>()
            .expect("actual constant author");
        assert_eq!(original.failure_fact(), expected);
    }
}
