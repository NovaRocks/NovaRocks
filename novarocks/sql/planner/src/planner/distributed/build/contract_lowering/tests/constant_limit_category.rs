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

use super::super::*;
use crate::compiler::SqlCompileError;
use novarocks_constant_types::ConstantError;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use novarocks_physical_plan::ConstantReferenceError;
use std::{error::Error, num::NonZeroU16};

#[test]
fn direct_reference_and_operational_constant_limits_keep_their_typed_category() {
    let sources = [
        ContractLoweringError::from(ConstantError::Limit("row limit")),
        ContractLoweringError::from(ConstantReferenceError::Constant(ConstantError::Limit(
            "row limit",
        ))),
        ContractLoweringError::from(SqlOperationalProjectionError::from(ConstantError::Limit(
            "row limit",
        ))),
        ContractLoweringError::from(SqlOperationalProjectionError::from(
            ConstantReferenceError::Constant(ConstantError::Limit("row limit")),
        )),
    ];
    let expected = FailureFact::new(
        FailureClass::Resource,
        FailureReason::new(domain::CONSTANT, NonZeroU16::new(2).unwrap()),
    );
    for source in sources {
        let original = ConstantError::Limit("row limit");
        assert!(
            matches!(&source, ContractLoweringError::ConstantSource(cause) if cause == &original)
        );
        assert_eq!(
            source.source().unwrap().downcast_ref::<ConstantError>(),
            Some(&original)
        );
        let compiled = SqlCompileError::from(source);
        let cause = compiled
            .source_failure()
            .expect("original constant domain source");
        assert_eq!(cause.downcast_ref::<ConstantError>(), Some(&original));
        assert_eq!(cause.failure_fact(), expected);
        assert!(matches!(compiled, SqlCompileError::CompilationSource(_)));
    }
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let source = ContractLoweringError::from(ConstantReferenceError::Constant(
            ConstantError::Control(cause.clone()),
        ));
        assert_eq!(SqlCompileError::from(source), SqlCompileError::from(cause));
    }
}

#[test]
fn constant_limit_diagnostic_text_does_not_author_a_constant_source() {
    for source in [
        ContractLoweringError::from(ConstantError::Invalid("row limit")),
        ContractLoweringError::from(SqlOperationalProjectionError::from(ConstantError::Invalid(
            "row limit",
        ))),
    ] {
        assert!(matches!(
            SqlCompileError::from(source),
            SqlCompileError::Compilation(_)
        ));
    }
}
