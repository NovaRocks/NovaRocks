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

use crate::*;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
fn fact(class: FailureClass, code: u16) -> FailureFact {
    FailureFact::new(
        class,
        FailureReason::new(domain::EXPRESSION, std::num::NonZeroU16::new(code).unwrap()),
    )
}
impl FailureProjection for ExpressionsCompileError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Expression(source) => source.failure_fact(),
            Self::Control(source) => source.failure_fact(),
        }
    }
}
impl FailureProjection for StaticExpressionError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::RuntimeBoundArena => fact(FailureClass::Invariant, 1),
            Self::InvalidReference => fact(FailureClass::Invariant, 3),
            Self::InvalidMetadataArity => fact(FailureClass::Invariant, 7),
            Self::ConstantTypeMismatch => fact(FailureClass::Invariant, 9),
        }
    }
}

impl FailureProjection for PrimitiveError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Control(e) => e.failure_fact(),
            Self::Comparison(e) => e.failure_fact(),
            Self::Cast(e) => e.failure_fact(),
            Self::Invalid(_) => fact(FailureClass::Invariant, 20),
        }
    }
}
impl FailureProjection for ExprCompileError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Construction(e) => e.failure_fact(),
            Self::BTree(e) => e.failure_fact(),
            Self::Publication(e) => e.failure_fact(),
            Self::Control(e) => e.failure_fact(),
            Self::Flow(e) => e.failure_fact(),
            Self::Primitive(e) => e.failure_fact(),
            Self::Constant(e) => e.failure_fact(),
            Self::Reference(e) => e.failure_fact(),
            Self::Binding(e) => e.failure_fact(),
            Self::Type(e) => e.failure_fact(),
            Self::Expressions(e) => e.failure_fact(),
            Self::Specialization(e) => e.failure_fact(),
            Self::Effects(e) => e.failure_fact(),
            Self::Arithmetic(e) => e.failure_fact(),
            Self::Cast(e) => e.failure_fact(),
            Self::Comparison(e) => e.failure_fact(),
            Self::JsonPath(e) => e.failure_fact(),
            Self::UnsupportedExpression(_) | Self::UnsupportedCall(_) => {
                fact(FailureClass::Unsupported, 21)
            }
            Self::Invalid(_) => fact(FailureClass::Invariant, 22),
        }
    }
}
impl<H: FailureProjection> FailureProjection for ExprCompileFailure<H> {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Control(e) => e.failure_fact(),
            Self::Creator(e) => e.failure_fact(),
            Self::Resource(e) => e.failure_fact(),
            Self::Owner(e) => e.failure_fact(),
        }
    }
}
