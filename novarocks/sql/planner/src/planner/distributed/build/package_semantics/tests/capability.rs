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

use super::super::super::contract_lowering::package_author_error as author_error;
use super::super::*;
use arrow::datatypes::{DataType, Field};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::{
    ArithmeticPrepareError as A, CastPrepareError as C, ComparisonPrepareError as B, KernelFailure,
};
use std::sync::Arc;

fn assert_primitive_source<E>(original: E)
where
    E: std::error::Error + FailureProjection + Clone + PartialEq + Send + Sync + 'static,
{
    let expected = original.failure_fact();
    let error = author_error(novarocks_expression::CallAuthorError::Capability(
        novarocks_expression::CapabilityRefusal::Primitive {
            source: novarocks_failure_types::SharedFailureCause::new(original.clone()),
            cast: None,
        },
    ));
    assert_eq!(error.failure_fact(), expected);
    assert!(std::error::Error::source(&error).is_some());
    let PackageSemanticsError::PrimitiveSource { source, cast } = error else {
        panic!("the original primitive must retain its typed source");
    };
    assert!(cast.is_none());
    assert_eq!(source.downcast_ref::<E>(), Some(&original));
    assert_eq!(source.failure_fact(), expected);
}

#[test]
fn package_semantics_keeps_exact_cast_refusals_separate_from_invalid_programs() {
    let from = DataType::List(Arc::new(Field::new("item", DataType::Int8, true)));
    let to = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    let error = author_error(novarocks_expression::CallAuthorError::Capability(
        novarocks_expression::CapabilityRefusal::Primitive {
            source: novarocks_failure_types::SharedFailureCause::new(C::Unsupported),
            cast: Some((from.clone(), to.clone())),
        },
    ));
    assert_eq!(error.failure_fact(), C::Unsupported.failure_fact());
    let PackageSemanticsError::PrimitiveSource { source, cast } = error else {
        panic!("exact cast capability source was lost");
    };
    assert_eq!(cast, Some((from, to)));
    assert_eq!(source.downcast_ref::<C>(), Some(&C::Unsupported));
    assert_primitive_source(C::TypeMismatch);
    let error = author_error(novarocks_expression::CallAuthorError::Invariant(
        novarocks_expression::InvariantRefusal::Source("UnsupportedCast diagnostic"),
    ));
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
}

#[test]
fn primitive_capability_refusals_remain_distinct_from_invalid_types() {
    assert_primitive_source(C::Unsupported);
    assert_primitive_source(A::Unsupported);
    assert_primitive_source(B::Unsupported);
    assert_primitive_source(C::TypeMismatch);
    assert_primitive_source(A::TypeMismatch);
    assert_primitive_source(B::TypeMismatch);
}

#[test]
fn actual_primitive_authors_keep_capability_sources_through_the_package_boundary() {
    use novarocks_functions::{
        CastOperation, PreparedArithmeticRecipe, PreparedCastRecipe, PreparedComparisonRecipe,
        PreparedNullSafeComparisonRecipe,
    };
    use novarocks_scalar_types::{
        ArithmeticOperator, ComparisonOperator, DecimalOverflowPolicy, FunctionValueType,
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    let value = |data_type| FunctionValueType::new(data_type, true);
    let from = value(DataType::List(Arc::new(Field::new(
        "item",
        DataType::Int8,
        true,
    ))));
    let to = value(DataType::List(Arc::new(Field::new(
        "item",
        DataType::Int64,
        true,
    ))));
    let cast = PreparedCastRecipe::try_new(
        CastOperation::Carrier,
        &from,
        &to,
        DecimalOverflowPolicy::OutputNull,
        false,
        None,
        &control,
    )
    .unwrap_err();
    assert_eq!(cast, C::Unsupported);
    assert_primitive_source(cast);
    let text = value(DataType::Utf8);
    let arithmetic = PreparedArithmeticRecipe::try_new(
        ArithmeticOperator::Add,
        &text,
        &text,
        &text,
        DecimalOverflowPolicy::OutputNull,
        false,
        &control,
    )
    .unwrap_err();
    assert_eq!(arithmetic, A::Unsupported);
    assert_primitive_source(arithmetic);
    let text_array = value(DataType::List(Arc::new(Field::new(
        "item",
        DataType::Utf8,
        true,
    ))));
    let comparison = PreparedComparisonRecipe::try_new(
        ComparisonOperator::Eq,
        &text_array,
        &text_array,
        &control,
    )
    .unwrap_err();
    assert_eq!(comparison, B::Unsupported);
    assert_primitive_source(comparison);
    let binary = value(DataType::Binary);
    let null_safe =
        PreparedNullSafeComparisonRecipe::try_new(&binary, &binary, &control).unwrap_err();
    assert_eq!(null_safe, B::Unsupported);
    assert_primitive_source(null_safe);
}

#[test]
fn primitive_kernel_sources_retain_capacity_type_and_stop_facts_without_reclassification() {
    use novarocks_failure_types::{FailureReason, domain};
    use std::num::NonZeroU16;
    for error in [
        KernelFailure::Capacity(novarocks_functions::KernelCapacityRefusal::new(
            FailureReason::new(domain::MEMORY, NonZeroU16::new(8).unwrap()),
            16,
            8,
            16,
        )),
        KernelFailure::from(novarocks_scalar_types::ValueTypeError::TooDeep),
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        KernelFailure::InvalidProgram(novarocks_functions::KernelDiagnostic::new(
            "UnsupportedCast",
        )),
        KernelFailure::Operational(novarocks_functions::KernelDiagnostic::new("unsupported")),
    ] {
        assert_primitive_source(C::Kernel(error.clone()));
        assert_primitive_source(A::Kernel(error.clone()));
        assert_primitive_source(B::Kernel(error));
    }
}

#[derive(Debug)]
struct DataClassControlSource;
impl std::fmt::Display for DataClassControlSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original caller refusal")
    }
}
impl std::error::Error for DataClassControlSource {}
impl FailureProjection for DataClassControlSource {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureFact, FailureReason, domain};
        FailureFact::new(
            FailureClass::Data,
            FailureReason::new(domain::SQL, std::num::NonZeroU16::new(65000).unwrap()),
        )
    }
}
impl novarocks_failure_types::OuterFailureProjection for DataClassControlSource {}

#[test]
fn package_semantics_capability_projection_preserves_original_control_causes() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
        CompileControlError::from_domain(novarocks_scalar_types::ValueTypeError::TooDeep),
        CompileControlError::from_domain(DataClassControlSource),
    ] {
        let expected = cause.failure_fact();
        let direct =
            PackageSemanticsError::from(PhysicalFragmentEffectsError::Control(cause.clone()));
        assert_eq!(direct.failure_fact(), expected);
        assert!(matches!(direct, PackageSemanticsError::Control(actual) if actual == cause));
        let authored = author_error(novarocks_expression::CallAuthorError::Control(
            cause.clone(),
        ));
        assert_eq!(authored.failure_fact(), expected);
        assert!(matches!(authored, PackageSemanticsError::Control(actual) if actual == cause));
    }
}
