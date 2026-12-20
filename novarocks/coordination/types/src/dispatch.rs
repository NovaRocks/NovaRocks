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

use novarocks_execution_types::OperationOutcome;

/// A verdict that was actually produced by a Worker operation.
///
/// The execution contract now contains only the closed Worker verdict set.
/// This wrapper keeps receipt settlement distinct from coordinator transport and
/// observation results at the query coordination boundary.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct WorkerReceiptOutcome(OperationOutcome);

impl WorkerReceiptOutcome {
    pub const fn from_contract(outcome: OperationOutcome) -> Self {
        Self(outcome)
    }

    pub const fn outcome(self) -> OperationOutcome {
        self.0
    }
}

/// Only a marked refusal proves non-admission of this generation.
/// Unclassified capacity may come from the response path.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum IngressRejection {
    WaitingCapacity,
    DataJobsFull,
    HandoffBlocked,
    RequestPreflight,
    BodyLimit,
    UnclassifiedCapacity,
}

impl IngressRejection {
    pub const fn is_busy(self) -> bool {
        matches!(
            self,
            Self::WaitingCapacity | Self::DataJobsFull | Self::HandoffBlocked
        )
    }

    pub const fn proves_non_admission(self) -> bool {
        !matches!(self, Self::UnclassifiedCapacity)
    }
}

/// The results of dispatching one immutable Worker operation.
///
/// A Worker receipt carries a validated Worker verdict. An ingress refusal
/// settles only its own send. Losing the transport response leaves the remote
/// effect unknown and authorizes replaying only that exact request.
/// Observation and destination delivery have separate event types.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum OperationDispatchResult {
    WorkerReceipt(WorkerReceiptOutcome),
    IngressRejected(IngressRejection),
    /// Deterministic failure before local submission.
    NonWorkerRejected,
    /// Permanent failure without a Worker verdict or proof of non-admission.
    UnclassifiedRejection,
    ApplyReplyContractViolation,
    TransportUnknown,
}

use std::fmt;
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum CapacityBound {
    /// A single indivisible request or its reply.
    OperationBytes { limit: usize, actual: usize },
    /// Edge-open versions one producer task can mint.
    ///
    /// A task mints one per edge-open decision and never reuses one, so this
    /// bound is the version space itself. It fails closed rather than wrapping
    /// because a wrapped version would claim to be the request that opened a
    /// different edge set.
    EdgeOpenVersions { limit: u32 },
}

/// Facts belong to the exact FE bound that refused this request. A numeric
/// limit alone does not reveal the request size or the aggregate live usage.
impl novarocks_execution_types::failure::FailureProjection for CapacityBound {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{
            FailureClass, FailureFact, FailureReason, ResourceDimension as D, ResourceFacts,
            ResourceScope as S, domain,
        };
        let (code, request_scope, constraint_scope, dimension, requested, limit) = match *self {
            Self::OperationBytes { limit, actual } => (
                47,
                Some(S::Request),
                Some(S::Request),
                D::Bytes,
                u64::try_from(actual).ok(),
                u64::try_from(limit).ok(),
            ),
            Self::EdgeOpenVersions { limit } => (
                49,
                Some(S::Task),
                Some(S::Task),
                D::Items,
                None,
                Some(u64::from(limit)),
            ),
        };
        FailureFact::new(
            FailureClass::Resource,
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(code).unwrap()),
        )
        .with_resource(ResourceFacts {
            request_scope,
            constraint_scope,
            dimension,
            requested,
            limit,
            required_growth: None,
            live: None,
            committed: None,
        })
    }
}

impl fmt::Display for CapacityBound {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OperationBytes { limit, actual } => write!(
                formatter,
                "operation message is {actual} bytes, limit is {limit}"
            ),
            Self::EdgeOpenVersions { limit } => {
                write!(formatter, "edge-open versions for one task reached {limit}")
            }
        }
    }
}
