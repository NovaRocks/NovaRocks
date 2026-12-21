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

//! Compiler-owned facts; diagnostic phase labels never choose a category.
use crate::{ConnectorPreparationError, FragmentCompileError, FragmentCreationError};
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use std::{error::Error, num::NonZeroU16};

#[repr(u16)]
enum Reason {
    Fragment = 2,
    Expression = 12,
    Channels = 20,
    Repeat = 21,
    Unpivot = 22,
}
fn fact(class: FailureClass, reason: Reason) -> FailureFact {
    FailureFact::new(
        class,
        FailureReason::new(
            domain::LOCAL_COMPILER,
            NonZeroU16::new(reason as u16).unwrap(),
        ),
    )
}
impl FailureProjection for FragmentCompileError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::ArrayProjection(source) => source.failure_fact(),
            Self::ProjectMetadataRequest(source) => source.failure_fact(),
            Self::ProjectMetadataHost { error } | Self::Owner { error, .. } => error.failure_fact(),
            Self::Control(source) => source.failure_fact(),
            Self::Unsupported { .. } => FailureFact::new(
                FailureClass::Unsupported,
                novarocks_failure_types::local_compiler_reason::UNSUPPORTED_FRAGMENT,
            ),
            Self::Invalid(_) => fact(FailureClass::Invariant, Reason::Fragment),
        }
    }
}
impl<H: FailureProjection> FailureProjection for FragmentCreationError<H> {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Control(source) => source.failure_fact(),
            Self::Creator(source) => source.failure_fact(),
            Self::Resource(source) => source.failure_fact(),
            Self::Compile(source) => source.failure_fact(),
        }
    }
}
impl<E: Error + FailureProjection + 'static> FailureProjection for ConnectorPreparationError<E> {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Control(source) => source.failure_fact(),
            Self::Read { error, .. } | Self::Write { error, .. } => error.failure_fact(),
        }
    }
}
impl FailureProjection for crate::expressions::ExpressionLoweringError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::BTree(source) => source.failure_fact(),
            Self::Control(source) => source.failure_fact(),
            Self::Constant(source) => source.failure_fact(),
            Self::Reference(source) => source.failure_fact(),
            Self::Binding(source) => source.failure_fact(),
            Self::Type(source) => source.failure_fact(),
            Self::Unit(source) => source.failure_fact(),
            Self::Specialization(source) => source.failure_fact(),
            Self::Effects(source) => source.failure_fact(),
            Self::Arithmetic(source) => source.failure_fact(),
            Self::Cast(source) => source.failure_fact(),
            Self::Comparison(source) => source.failure_fact(),
            Self::UnsupportedCall(_) => FailureFact::new(
                FailureClass::Unsupported,
                novarocks_failure_types::local_compiler_reason::UNSUPPORTED_CALL,
            ),
            Self::Invalid(_) => fact(FailureClass::Invariant, Reason::Expression),
        }
    }
}
impl FailureProjection for crate::channels::ChannelLoweringError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Control(source) => source.failure_fact(),
            Self::ValueType(source) => source.failure_fact(),
            Self::Repeat(source) => source.failure_fact(),
            Self::Unpivot(source) => source.failure_fact(),
            Self::Compile(source) => source.failure_fact(),
            Self::Invalid(_) => fact(FailureClass::Invariant, Reason::Channels),
        }
    }
}
impl FailureProjection for crate::repeat::RepeatLoweringError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Control(source) => source.failure_fact(),
            Self::ValueType(source) => source.failure_fact(),
            Self::Layout(source) => source.failure_fact(),
            Self::Invalid(_) => fact(FailureClass::Invariant, Reason::Repeat),
        }
    }
}
impl FailureProjection for crate::unpivot::UnpivotLoweringError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Control(source) => source.failure_fact(),
            Self::ValueType(source) => source.failure_fact(),
            Self::Layout(source) => source.failure_fact(),
            Self::Constant(source) => source.failure_fact(),
            Self::Invalid(_) => fact(FailureClass::Invariant, Reason::Unpivot),
        }
    }
}

#[cfg(test)]
mod tests;
