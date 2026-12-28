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

//! Hierarchical statement admission. The caller owns the original decision and
//! determines when a claimed statement has finished publishing its results.
mod admission;
mod configuration;
pub use configuration::*;
mod decision;
mod quota;
pub use admission::*;
pub use decision::*;
pub use quota::QuotaSettings;

/// The coordinator's default resource group counts statements only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionConfig {
    pub query_concurrency_limit: usize,
    pub waiting_limit: usize,
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            query_concurrency_limit: 1000,
            waiting_limit: 5000,
        }
    }
}

impl AdmissionConfig {
    pub fn validate(&self) -> Result<(), AdmissionError> {
        for (name, value) in [
            ("query_concurrency_limit", self.query_concurrency_limit),
            ("waiting_limit", self.waiting_limit),
        ] {
            if !(1..=i32::MAX as usize).contains(&value) {
                return Err(AdmissionError::InvalidConfig(name));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionError {
    InvalidConfig(&'static str),
    /// Protected configuration origin. Never include it in public detail.
    InvalidQuotaDuration {
        file: Option<std::sync::Arc<std::path::Path>>,
        field: String,
    },
    Closed,
    QueryQueueFull(QueueLimit),
    NoMatchingGroup,
    Expansion(ExpansionFailure),
    InvalidGroupContext,
    ParentHasWaiters,
    PolicyConflict,
    NonLeaf,
    NonPositiveQueryPriority,
    Cancelled(CancellationReason),
    AlreadySubmitted,
    DeadlineOverflow,
}

impl AdmissionError {
    pub fn is_rejection(&self) -> bool {
        matches!(
            self,
            Self::Closed
                | Self::ParentHasWaiters
                | Self::PolicyConflict
                | Self::NonLeaf
                | Self::QueryQueueFull(_)
                | Self::NonPositiveQueryPriority
        )
    }
}
impl std::fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidConfig(key) => write!(f, "Invalid admission setting: {key}"),
            Self::InvalidQuotaDuration { .. } => {
                f.write_str("Resource group quota duration exceeds the millisecond range")
            }
            Self::Closed => f.write_str("Server is shutting down"),
            Self::NonPositiveQueryPriority => f.write_str("Query priority must be positive"),
            Self::QueryQueueFull(QueueLimit::Default) => {
                f.write_str("Too many queued queries for resource group 'global'")
            }
            Self::QueryQueueFull(QueueLimit::File { .. }) => {
                f.write_str("Too many queued queries for the selected resource group")
            }
            Self::NoMatchingGroup => f.write_str("No matching resource group found"),
            Self::Expansion(ExpansionFailure::MissingCapture) => {
                f.write_str("Missing resource group capture")
            }
            Self::Expansion(ExpansionFailure::EmptySegment) => {
                f.write_str("Empty resource group segment")
            }
            Self::ParentHasWaiters => {
                f.write_str("Cannot add a subgroup while queries are queued in the parent")
            }
            Self::PolicyConflict => {
                f.write_str("The parent group requires query priority scheduling")
            }
            Self::NonLeaf => f.write_str("Cannot submit a query to a non-leaf resource group"),
            Self::InvalidGroupContext => f.write_str("Invalid resource group selection context"),
            Self::Cancelled(reason) => write!(f, "Statement cancelled: {reason:?}"),
            Self::DeadlineOverflow => f.write_str("Statement deadline exceeds the monotonic clock"),
            Self::AlreadySubmitted => f.write_str("Statement already submitted"),
        }
    }
}
impl std::error::Error for AdmissionError {}

use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use std::num::NonZeroU16;

/// Public identity of the original resource group's queue rejection.
pub const QUERY_QUEUE_FULL: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(15).unwrap());

pub const NON_POSITIVE_QUERY_PRIORITY: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(16).unwrap());

pub const NO_MATCHING_GROUP: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(17).unwrap());
pub const MISSING_CAPTURE: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(18).unwrap());
pub const EMPTY_SEGMENT: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(19).unwrap());
pub const PARENT_HAS_WAITERS: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(20).unwrap());
pub const POLICY_CONFLICT: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(21).unwrap());
pub const NON_LEAF: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(22).unwrap());
pub const INVALID_GROUP_CONTEXT: FailureReason =
    FailureReason::new(domain::WORKLOAD, NonZeroU16::new(23).unwrap());
impl FailureProjection for AdmissionError {
    fn failure_fact(&self) -> FailureFact {
        let reason = |code| FailureReason::new(domain::WORKLOAD, NonZeroU16::new(code).unwrap());
        match self {
            Self::NoMatchingGroup => FailureFact::new(FailureClass::Data, NO_MATCHING_GROUP),
            Self::Expansion(ExpansionFailure::MissingCapture) => {
                FailureFact::new(FailureClass::Invariant, MISSING_CAPTURE)
            }
            Self::Expansion(ExpansionFailure::EmptySegment) => {
                FailureFact::new(FailureClass::Invariant, EMPTY_SEGMENT)
            }
            Self::ParentHasWaiters => FailureFact::new(FailureClass::Invariant, PARENT_HAS_WAITERS),
            Self::PolicyConflict => FailureFact::new(FailureClass::Invariant, POLICY_CONFLICT),
            Self::NonLeaf => FailureFact::new(FailureClass::Invariant, NON_LEAF),
            Self::InvalidGroupContext => {
                FailureFact::new(FailureClass::Invariant, INVALID_GROUP_CONTEXT)
            }
            Self::QueryQueueFull(_) => FailureFact::new(FailureClass::Resource, QUERY_QUEUE_FULL),
            Self::NonPositiveQueryPriority => {
                FailureFact::new(FailureClass::Data, NON_POSITIVE_QUERY_PRIORITY)
            }
            Self::DeadlineOverflow | Self::InvalidConfig(_) | Self::InvalidQuotaDuration { .. } => {
                FailureFact::new(FailureClass::Invariant, reason(1))
            }
            Self::AlreadySubmitted => FailureFact::new(FailureClass::Invariant, reason(9)),
            Self::Closed => FailureFact::stop_observation(reason(2)),
            Self::Cancelled(_) => FailureFact::stop_observation(reason(6)),
        }
    }
}
