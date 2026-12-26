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

//! Preserve the source of refusal across statement execution and delivery.

use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use novarocks_query_admission::{AdmissionError, CancellationReason};
use novarocks_query_results::ResultError;
use std::num::NonZeroU16;

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum StatementError {
    Admission(AdmissionError),
    Result(ResultError),
    Cancelled(CancellationReason),
    InvalidConfig(&'static str),
    NotReady,
    Closed,
    Released,
    Conflict,
    Capacity(&'static str),
    ArithmeticOverflow,
}

impl From<AdmissionError> for StatementError {
    fn from(error: AdmissionError) -> Self {
        match error {
            AdmissionError::Cancelled(reason) => Self::Cancelled(reason),
            original => Self::Admission(original),
        }
    }
}

impl From<ResultError> for StatementError {
    fn from(error: ResultError) -> Self {
        Self::Result(error)
    }
}

impl std::fmt::Display for StatementError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Admission(error) => error.fmt(f),
            Self::Result(error) => error.fmt(f),
            Self::Cancelled(reason) => write!(f, "Statement cancelled: {reason:?}"),
            Self::InvalidConfig(field) => write!(f, "Invalid executor setting: {field}"),
            Self::NotReady => f.write_str("Executor is not ready"),
            Self::Closed => f.write_str("Executor is closed"),
            Self::Released => f.write_str("Statement operation already finished"),
            Self::Conflict => f.write_str("Conflicting statement binding"),
            Self::Capacity(resource) => write!(f, "Insufficient capacity: {resource}"),
            Self::ArithmeticOverflow => f.write_str("Statement accounting overflow"),
        }
    }
}

impl std::error::Error for StatementError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Admission(error) => Some(error),
            Self::Result(error) => Some(error),
            _ => None,
        }
    }
}

impl FailureProjection for StatementError {
    fn failure_fact(&self) -> FailureFact {
        let reason = |code| FailureReason::new(domain::WORKLOAD, NonZeroU16::new(code).unwrap());
        match self {
            Self::Admission(error) => error.failure_fact(),
            Self::Cancelled(_) => FailureFact::stop_observation(reason(6)),
            Self::Closed => FailureFact::stop_observation(reason(2)),
            Self::Released => FailureFact::stop_observation(reason(4)),
            Self::NotReady => FailureFact::new(FailureClass::Control, reason(3)),
            Self::Capacity(_) => FailureFact::new(FailureClass::Resource, reason(7)),
            Self::ArithmeticOverflow | Self::Result(ResultError::ArithmeticOverflow) => {
                FailureFact::new(FailureClass::Resource, reason(13))
            }
            Self::Result(ResultError::Conflict) | Self::Conflict => {
                FailureFact::new(FailureClass::Invariant, reason(11))
            }
            Self::InvalidConfig(_) => FailureFact::new(FailureClass::Invariant, reason(1)),
        }
    }
}
