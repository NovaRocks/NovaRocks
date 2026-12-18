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

use super::super::super::physical_aggregate_requests::PhysicalAggregateRequestError as A;
use super::super::super::physical_call_arguments::PhysicalArgumentError;
use super::super::super::physical_table_requests::PhysicalTableRequestError as T;
use super::super::super::physical_window_requests::PhysicalWindowRequestError as W;
use super::super::super::physical_writer_requests::PhysicalWriterRequestError as R;
use super::super::*;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use novarocks_functions::ConstantError;
use std::{error::Error, num::NonZeroU16};

fn argument(reference: bool) -> PhysicalArgumentError {
    let original = ConstantError::Limit("rows exceed policy");
    if reference {
        PhysicalArgumentError::from(novarocks_physical_plan::ConstantReferenceError::Constant(
            original,
        ))
    } else {
        PhysicalArgumentError::from(original)
    }
}

#[test]
fn typed_limits_survive_all_physical_call_argument_wrappers() {
    let expected = FailureFact::new(
        FailureClass::Resource,
        FailureReason::new(domain::CONSTANT, NonZeroU16::new(2).unwrap()),
    );
    for reference in [false, true] {
        let errors = [
            PhysicalFragmentEffectsError::WindowRequest(W::Argument(argument(reference))),
            PhysicalFragmentEffectsError::AggregateRequest(A::Argument(argument(reference))),
            PhysicalFragmentEffectsError::TableRequest(T::Argument(argument(reference))),
            PhysicalFragmentEffectsError::WriterRequest(R::Aggregate(A::Argument(argument(
                reference,
            )))),
        ];
        for error in errors {
            let error = PackageSemanticsError::from(error);
            let original = ConstantError::Limit("rows exceed policy");
            assert!(
                matches!(&error, PackageSemanticsError::ConstantSource(cause) if cause == &original)
            );
            assert_eq!(
                error.source().unwrap().downcast_ref::<ConstantError>(),
                Some(&original)
            );
            assert_eq!(error.failure_fact(), expected);
        }
    }
    for argument in [
        PhysicalArgumentError::from(ConstantError::Invalid("rows exceed policy")),
        PhysicalArgumentError::from(novarocks_physical_plan::ConstantReferenceError::Constant(
            ConstantError::Invalid("rows exceed policy"),
        )),
        PhysicalArgumentError::from(ConstantError::Type(
            novarocks_scalar_types::ValueTypeError::TooDeep,
        )),
    ] {
        let error = PhysicalFragmentEffectsError::TableRequest(T::Argument(argument));
        assert!(matches!(
            PackageSemanticsError::from(error),
            PackageSemanticsError::Effects(_)
        ));
    }
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let error =
            PackageSemanticsError::from(PhysicalFragmentEffectsError::Control(cause.clone()));
        assert!(matches!(&error, PackageSemanticsError::Control(actual) if actual == &cause));
        assert_eq!(error.failure_fact(), cause.failure_fact());
    }
}
