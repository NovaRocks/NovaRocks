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

//! Creation cost and neutral admission results.
use novarocks_execution_types::operation::DomainFailureOutcome;
use novarocks_execution_types::{OperationDomainFailure, OperationOutcome};
use std::num::NonZeroU64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PayloadId(pub u64);
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CreationCost {
    pub input_retained_bytes: u64,
    pub ingress_retained_bytes: u64,
    pub structural_bytes: u64,
}
impl CreationCost {
    pub fn preparation_bytes(self) -> Option<u64> {
        self.input_retained_bytes
            .checked_add(self.ingress_retained_bytes)?
            .checked_add(self.structural_bytes)
    }
}
/// The exact pre-Accepted refusal. Typed domain provenance remains intact
/// through Creating settlement and entity replay; this carries no raw source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionRefusal {
    Verdict(OperationOutcome),
    Domain(DomainFailureOutcome, OperationDomainFailure),
}
impl AdmissionRefusal {
    pub const fn outcome(&self) -> OperationOutcome {
        match self {
            Self::Verdict(outcome) => *outcome,
            Self::Domain(outcome, _) => outcome.outcome(),
        }
    }
}
impl From<OperationOutcome> for AdmissionRefusal {
    fn from(outcome: OperationOutcome) -> Self {
        Self::Verdict(outcome)
    }
}
/// The host correlates this local request ordinal to the original runtime work.
/// Distinct callers of the same operation keep independent reply deadlines.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestReplyTag {
    pub token: NonZeroU64,
    pub operation: novarocks_execution_types::TaskOperationId,
    pub deadline: crate::retention::MonotonicInstant,
}
