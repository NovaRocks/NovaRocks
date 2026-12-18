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

//! Typed failures from the original SQL lowering and package admission.
//! Error projection remains shared with that original author; this module
//! never prepares effects, rebuilds control or reconstructs call requests.

use std::fmt;

use super::expression_occurrences::ExpressionOccurrenceError;
use super::lowered_draft::SqlSourceJournalError;
use super::physical_fragment_effects::PhysicalFragmentEffectsError;
use novarocks_functions::FunctionSpecializationFailure;
use novarocks_physical_plan::FrozenPruningError;
use novarocks_scalar_types::CompileControlError;
#[cfg(test)]
use novarocks_scalar_types::{CompilePhase, PureCompileControl};

#[derive(Debug)]
pub enum PackageSemanticsError {
    Control(CompileControlError),
    /// The original constant admission owner, without reclassifying its limit.
    ConstantSource(novarocks_functions::ConstantError),
    Occurrence(String),
    Journal(String),
    Effects(String),
    FunctionSource(FunctionSpecializationFailure),
    /// An exact prepared-primitive capability refusal, before package extraction.
    UnsupportedCapability(String),
    /// The actual primitive author retains its class, reason and source.
    PrimitiveSource {
        source: novarocks_failure_types::SharedFailureCause,
        cast: Option<(arrow::datatypes::DataType, arrow::datatypes::DataType)>,
    },
    Pruning(String),
    InvalidSource(&'static str),
}
impl fmt::Display for PackageSemanticsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(cause) => cause.fmt(f),
            Self::ConstantSource(cause) => write!(f, "constant admission limit: {cause}"),
            Self::Occurrence(detail) => write!(f, "package expression occurrences: {detail}"),
            Self::Journal(detail) => write!(f, "package call source: {detail}"),
            Self::Effects(detail) => write!(f, "package call effects: {detail}"),
            Self::FunctionSource(cause) => cause.fmt(f),
            Self::UnsupportedCapability(detail) => f.write_str(detail),
            Self::PrimitiveSource { source, cast } => match cast {
                Some((from, to)) => write!(f, "package cast {from:?} to {to:?}: {source}"),
                None => source.fmt(f),
            },
            Self::Pruning(detail) => write!(f, "package pruning: {detail}"),
            Self::InvalidSource(detail) => f.write_str(detail),
        }
    }
}
impl std::error::Error for PackageSemanticsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(cause) => Some(cause),
            Self::ConstantSource(cause) => Some(cause),
            Self::FunctionSource(cause) => Some(cause),
            Self::PrimitiveSource { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for PackageSemanticsError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        let (class, code) = match self {
            Self::Control(cause) => return cause.failure_fact(),
            Self::ConstantSource(cause) => return cause.failure_fact(),
            Self::FunctionSource(cause) => return cause.failure_fact(),
            Self::PrimitiveSource { source, .. } => return source.failure_fact(),
            Self::Occurrence(_) => (FailureClass::Invariant, 7),
            Self::Journal(_) => (FailureClass::Invariant, 8),
            Self::Effects(_) => (FailureClass::Invariant, 9),
            Self::UnsupportedCapability(_) => (FailureClass::Unsupported, 10),
            Self::Pruning(_) => (FailureClass::Invariant, 11),
            Self::InvalidSource(_) => (FailureClass::Invariant, 13),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::SQL, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
impl From<CompileControlError> for PackageSemanticsError {
    fn from(cause: CompileControlError) -> Self {
        Self::Control(cause)
    }
}
impl From<ExpressionOccurrenceError> for PackageSemanticsError {
    fn from(error: ExpressionOccurrenceError) -> Self {
        match error {
            ExpressionOccurrenceError::Control(cause) => Self::Control(cause),
            ExpressionOccurrenceError::Function(cause) => Self::FunctionSource(cause),
            other => Self::Occurrence(format!("{other:?}")),
        }
    }
}
impl From<SqlSourceJournalError> for PackageSemanticsError {
    fn from(error: SqlSourceJournalError) -> Self {
        match error {
            SqlSourceJournalError::Control(cause) => Self::Control(cause),
            other => Self::Journal(format!("{other:?}")),
        }
    }
}
/// Only the typed constant owner can identify structural constant limits.
/// Similar diagnostic text from invalid sources or real control never qualifies.
fn constant_limit_from_effects(
    error: PhysicalFragmentEffectsError,
) -> Result<novarocks_functions::ConstantError, PhysicalFragmentEffectsError> {
    use super::physical_aggregate_requests::PhysicalAggregateRequestError as A;
    use super::physical_table_requests::PhysicalTableRequestError as T;
    use super::physical_window_requests::PhysicalWindowRequestError as W;
    use super::physical_writer_requests::PhysicalWriterRequestError as R;
    match error {
        PhysicalFragmentEffectsError::WindowRequest(W::Argument(argument)) => argument
            .into_constant_limit()
            .map_err(|argument| PhysicalFragmentEffectsError::WindowRequest(W::Argument(argument))),
        PhysicalFragmentEffectsError::AggregateRequest(A::Argument(argument)) => {
            argument.into_constant_limit().map_err(|argument| {
                PhysicalFragmentEffectsError::AggregateRequest(A::Argument(argument))
            })
        }
        PhysicalFragmentEffectsError::TableRequest(T::Argument(argument)) => argument
            .into_constant_limit()
            .map_err(|argument| PhysicalFragmentEffectsError::TableRequest(T::Argument(argument))),
        PhysicalFragmentEffectsError::WriterRequest(R::Aggregate(A::Argument(argument))) => {
            argument.into_constant_limit().map_err(|argument| {
                PhysicalFragmentEffectsError::WriterRequest(R::Aggregate(A::Argument(argument)))
            })
        }
        other => Err(other),
    }
}

impl From<PhysicalFragmentEffectsError> for PackageSemanticsError {
    fn from(error: PhysicalFragmentEffectsError) -> Self {
        let error = match constant_limit_from_effects(error) {
            Ok(cause) => return Self::ConstantSource(cause),
            Err(error) => error,
        };
        use super::{
            physical_aggregate_occurrences::PhysicalAggregateOccurrenceError,
            physical_table_occurrences::PhysicalTableOccurrenceError,
            physical_window_occurrences::PhysicalWindowOccurrenceError,
            physical_writer_occurrences::PhysicalWriterOccurrenceError,
        };
        use ExpressionOccurrenceError::Function;
        use PhysicalFragmentEffectsError as Effects;
        match error {
            PhysicalFragmentEffectsError::Control(cause) => Self::Control(cause),
            Effects::Occurrence(Function(cause))
            | Effects::Aggregate(PhysicalAggregateOccurrenceError::Function(Function(cause)))
            | Effects::Window(PhysicalWindowOccurrenceError::Function(Function(cause)))
            | Effects::Table(PhysicalTableOccurrenceError::Function(Function(cause)))
            | Effects::Writer(PhysicalWriterOccurrenceError::Function(Function(cause))) => {
                Self::FunctionSource(cause)
            }
            other => Self::Effects(format!("{other:?}")),
        }
    }
}
impl From<novarocks_physical_plan::FrozenCallError> for PackageSemanticsError {
    fn from(error: novarocks_physical_plan::FrozenCallError) -> Self {
        match error {
            novarocks_physical_plan::FrozenCallError::Control(cause) => Self::Control(cause),
            error => Self::from(PhysicalFragmentEffectsError::Calls(error)),
        }
    }
}
impl From<FrozenPruningError> for PackageSemanticsError {
    fn from(error: FrozenPruningError) -> Self {
        match error {
            FrozenPruningError::Control(cause) => Self::Control(cause),
            other => Self::Pruning(format!("{other:?}")),
        }
    }
}

#[cfg(test)]
mod tests;
