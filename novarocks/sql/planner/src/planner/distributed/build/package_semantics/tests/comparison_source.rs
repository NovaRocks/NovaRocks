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
use arrow::datatypes::{DataType, Field};
use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
use novarocks_functions::{ComparisonPrepareError, PreparedComparisonRecipe};
use novarocks_scalar_types::{ComparisonOperator, FunctionValueType};
use std::{error::Error, sync::Arc};

fn domain(data_type: DataType) -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(data_type, true)
}

fn package(original: ComparisonPrepareError) -> PackageSemanticsError {
    if let Some(control) = original.control_error() {
        return PackageSemanticsError::Control(control);
    }
    PackageSemanticsError::PrimitiveSource {
        source: SharedFailureCause::new(original),
        cast: None,
    }
}

#[test]
fn actual_comparison_recipe_refusal_and_mismatch_keep_distinct_original_sources() {
    let nested = domain(DataType::List(Arc::new(Field::new(
        "item",
        DataType::Utf8,
        true,
    ))));
    let left = domain(DataType::Int32);
    let right = domain(DataType::Int64);
    for (left, right, expected_original, expected_class) in [
        (
            &nested,
            &nested,
            ComparisonPrepareError::Unsupported,
            FailureClass::Unsupported,
        ),
        (
            &left,
            &right,
            ComparisonPrepareError::TypeMismatch,
            FailureClass::Invariant,
        ),
    ] {
        let original = PreparedComparisonRecipe::try_new(
            ComparisonOperator::Eq,
            left,
            right,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap_err();
        assert_eq!(original, expected_original);
        let expected = original.failure_fact();
        assert_eq!(expected.class(), expected_class);
        let error = package(original.clone());
        assert_eq!(error.failure_fact(), expected);
        let PackageSemanticsError::PrimitiveSource { source, cast: None } = &error else {
            panic!("comparison source was replaced by a SQL diagnostic");
        };
        assert_eq!(
            source.downcast_ref::<ComparisonPrepareError>(),
            Some(&original)
        );
        assert_eq!(source.detail(), original.to_string());
        assert_eq!(error.to_string(), original.to_string());
        let retained = error
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        assert_eq!(retained, source);
        assert_eq!(
            retained
                .source()
                .unwrap()
                .downcast_ref::<ComparisonPrepareError>(),
            Some(&original)
        );
    }
    let invalid = PackageSemanticsError::Effects("comparison unsupported".into());
    assert!(matches!(invalid, PackageSemanticsError::Effects(_)));
    assert_eq!(invalid.failure_fact().class(), FailureClass::Invariant);
}

struct Refuse(CompileControlError);
impl PureCompileControl for Refuse {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Err(self.0.clone())
    }
}

#[test]
fn actual_comparison_control_refusal_keeps_all_original_control_causes() {
    use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;
    let source = SharedFailureCause::new(LayoutResourceError::SourceModel);
    let value = domain(DataType::Int32);
    for control in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
        CompileControlError::Source(source.clone()),
    ] {
        let original = PreparedComparisonRecipe::try_new(
            ComparisonOperator::Eq,
            &value,
            &value,
            &Refuse(control.clone()),
        )
        .unwrap_err();
        assert_eq!(original.control_error(), Some(control.clone()));
        let error = package(original);
        assert_eq!(error.failure_fact(), control.failure_fact());
        assert!(matches!(error, PackageSemanticsError::Control(actual) if actual == control));
    }
}

#[test]
fn comparison_kernel_source_keeps_its_real_invalid_author() {
    use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;
    let kernel = novarocks_functions::KernelFailure::from_domain(LayoutResourceError::SourceModel);
    let original = ComparisonPrepareError::Kernel(kernel);
    let expected = original.failure_fact();
    let error = package(original.clone());
    assert_eq!(error.failure_fact(), expected);
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
    let PackageSemanticsError::PrimitiveSource { source, cast: None } = error else {
        panic!("the original kernel source was not retained");
    };
    assert_eq!(
        source.downcast_ref::<ComparisonPrepareError>(),
        Some(&original)
    );
    let comparison = source.downcast_ref::<ComparisonPrepareError>().unwrap();
    let retained_kernel = comparison
        .source()
        .unwrap()
        .downcast_ref::<novarocks_functions::KernelFailure>()
        .unwrap();
    assert!(
        matches!(comparison, ComparisonPrepareError::Kernel(expected) if expected == retained_kernel)
    );
    assert_eq!(retained_kernel.failure_fact(), expected);
}
