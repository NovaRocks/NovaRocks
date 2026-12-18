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

//! Check the private owner variants behind public failure categories.

use super::*;
use std::convert::Infallible;

#[test]
fn explicit_capabilities_keep_their_compiler_reasons_through_private_ownership() {
    use crate::expressions::ExpressionLoweringError;
    use novarocks_physical_plan::{NodeId, PhysicalCallSite};
    let errors = [
        (
            FragmentCompileError::Unsupported {
                node: Some(NodeId::new(7)),
                feature: "FULL OUTER hash join",
            },
            1,
        ),
        (
            FragmentCompileError::from(ExpressionLoweringError::from(
                novarocks_expression::ExprCompileError::UnsupportedExpression(
                    novarocks_expression_types::ExprId::new(7),
                ),
            )),
            21,
        ),
        (
            FragmentCompileError::from(ExpressionLoweringError::UnsupportedCall(
                PhysicalCallSite::Table {
                    node: NodeId::new(7),
                },
            )),
            11,
        ),
    ];
    for (error, reason) in errors {
        let fact = error.failure_fact();
        assert_eq!(fact.class(), FailureClass::Unsupported);
        assert_eq!(
            fact.reason().domain(),
            if reason == 21 {
                domain::EXPRESSION.get()
            } else {
                domain::LOCAL_COMPILER.get()
            }
        );
        assert_eq!(fact.reason().code(), reason);
        if reason != 1 {
            assert!(
                error
                    .source()
                    .unwrap()
                    .source()
                    .unwrap()
                    .is::<ExpressionLoweringError>()
            );
        }
    }
    let invalid = FragmentCompileError::Invalid("unsupported diagnostic");
    assert_eq!(invalid.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(invalid.failure_fact().reason().code(), 2);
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
