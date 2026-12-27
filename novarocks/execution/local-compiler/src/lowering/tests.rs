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

//! Check capability identity through private expression failures.

mod requests;

use super::*;
use novarocks_expression_types::ExprId;
use novarocks_functions::{
    FunctionBindingError, FunctionOverloadId, FunctionSpecializationFailure,
};

#[test]
fn capability_identity_survives_private_expression_ownership() {
    let overload = FunctionOverloadId::try_new("fixture/missing/pure-v1").unwrap();
    for error in [
        ExpressionLoweringError::from(
            novarocks_expression::ExprCompileError::UnsupportedExpression(ExprId::new(7)),
        ),
        ExpressionLoweringError::Binding(FunctionBindingError::UnavailableImplementation(
            overload.clone(),
        )),
        ExpressionLoweringError::Specialization(
            FunctionSpecializationFailure::MissingPureImplementation(overload),
        ),
    ] {
        let error = FragmentCompileError::from(error);
        assert!(matches!(error, FragmentCompileError::Owner { .. }));
        assert!(error.is_unsupported(), "{error}");
    }
    assert!(
        FragmentCompileError::Unsupported {
            node: None,
            feature: "FULL OUTER hash join"
        }
        .is_unsupported()
    );
    for error in [
        FragmentCompileError::from(ExpressionLoweringError::Invalid(
            "unsupported is diagnostic text",
        )),
        FragmentCompileError::from(ExpressionLoweringError::Binding(
            FunctionBindingError::UnknownFunction,
        )),
        FragmentCompileError::Invalid("unsupported is diagnostic text"),
        FragmentCompileError::Control(CompileControlError::Cancelled),
        FragmentCompileError::Control(CompileControlError::ResourceExhausted),
    ] {
        assert!(!error.is_unsupported(), "{error}");
    }
}
