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

//! Internal analyzer context attaches argument spans while preserving the original typed failure.
#[test]
fn original_coercion_fact_survives_analyze_context_and_clone() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let cause = novarocks_scalar_types::decimal_compare_type(
        &arrow::datatypes::DataType::Decimal256(76, 0),
        &arrow::datatypes::DataType::Decimal256(76, 38),
    )
    .unwrap_err();
    let fact = cause.failure_fact();
    let error = AnalyzeError::domain_source(cause).at_type_mismatch(Span::new(7, 8));
    let cloned = error.clone().at_invalid_argument(Span::new(9, 10));
    assert_eq!(error.source_failure(), cloned.source_failure());
    assert_eq!(cloned.source_failure().unwrap().failure_fact(), fact);
    assert_eq!(fact.class(), FailureClass::Representation);
    assert_eq!(cloned.span(), Some(Span::new(9, 10)));
    assert_eq!(cloned.kind(), AnalyzeErrorKind::InvalidArgument);
    assert!(
        cloned
            .source_failure()
            .unwrap()
            .downcast_ref::<novarocks_scalar_types::ComparisonCoercionFailure>()
            .is_some()
    );
}

use super::*;

#[test]
fn unsupported_expression_keeps_its_code_through_argument_context() {
    let error = AnalyzeError::unsupported_expression("unsupported conversion", Span::new(1, 2))
        .at_type_mismatch(Span::new(7, 8))
        .at_invalid_argument(Span::new(9, 10));
    assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedExpression);
    assert_eq!(error.code().as_str(), "sql.analyze.unsupported_expression");
    assert_eq!(error.span(), Some(Span::new(9, 10)));
    assert!(error.source_failure().is_none());
}

#[test]
fn missing_pure_implementation_keeps_its_own_code_through_argument_context() {
    let overload =
        novarocks_functions::FunctionOverloadId::try_new("fixture/missing/pure-v1").unwrap();
    let error = AnalyzeError::function_binding(
        novarocks_functions::FunctionBindingError::UnavailableImplementation(overload),
    );
    let error = error
        .at_type_mismatch(Span::new(7, 8))
        .at_invalid_argument(Span::new(7, 8));
    assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
    assert_eq!(
        error.code().as_str(),
        "sql.analyze.unavailable_implementation"
    );
    let user = error.to_user_error(None);
    assert_eq!(
        user.code().as_str(),
        "sql.analyze.unavailable_implementation"
    );
    assert_eq!(
        AnalyzeErrorKind::UnsupportedExpression
            .descriptor()
            .code
            .as_str(),
        "sql.analyze.unsupported_expression"
    );
}
