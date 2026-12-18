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

//! Inspect the source chain produced by private constant error conversions.

use super::*;
use novarocks_functions::ConstantError;
use std::{convert::Infallible, error::Error};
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
#[test]
fn compiler_publication_carries_the_real_program_reserve_error() {
    let source = Vec::<u64>::new().try_reserve_exact(usize::MAX).unwrap_err();
    let source =
        novarocks_local_program::ProgramCreationFailure::<Infallible, Infallible>::Capacity(source);
    let expected = source.failure_fact();
    let novarocks_local_program::ProgramCreationFailure::Capacity(source) = source else {
        unreachable!()
    };
    let compiled = crate::creation::program_publication_failure(source);
    assert_eq!(compiled.failure_fact(), expected);
    let program = compiled
        .source()
        .unwrap()
        .source()
        .unwrap()
        .downcast_ref::<novarocks_local_program::ProgramCreationFailure<Infallible, Infallible>>()
        .expect("actual program publication owner");
    assert!(
        program
            .source()
            .unwrap()
            .is::<std::collections::TryReserveError>()
    );
}
