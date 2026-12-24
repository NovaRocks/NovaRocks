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

use std::fmt;

use novarocks_execution::runtime_filter::{
    RuntimeFilterContribution, RuntimeFilterContributionKind, RuntimeFilterExecutionContract,
    RuntimeFilterProducerContract, contribution,
};

use super::{BackendChannelIdentity, BackendCoverage, BackendParticipantIdentity};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendInstallPolicyError {
    ZeroContributionBudget,
    ContributionTooLarge,
    ContributionKindMismatch,
    ContributionDigestMismatch,
    ContributionDecodeFailed(contribution::ContributionCodecError),
}

impl fmt::Display for BackendInstallPolicyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "invalid Backend runtime-filter install policy: {self:?}"
        )
    }
}

impl std::error::Error for BackendInstallPolicyError {}

/// Backend-private install policy for a single producer channel. Fragment
/// roles, contribution format, and reduction legality remain Execution-owned
/// values; this type adds the participant authority, coverage, and resource
/// ceiling that only Backend owns.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendInstallPolicy {
    channel: BackendChannelIdentity,
    producer: RuntimeFilterProducerContract,
    coverage: BackendCoverage,
    max_contribution_bytes: usize,
}

impl BackendInstallPolicy {
    pub fn new(
        participant: BackendParticipantIdentity,
        producer: RuntimeFilterProducerContract,
        coverage: BackendCoverage,
        max_contribution_bytes: usize,
    ) -> Result<Self, BackendInstallPolicyError> {
        if max_contribution_bytes == 0 {
            return Err(BackendInstallPolicyError::ZeroContributionBudget);
        }
        Ok(Self {
            channel: BackendChannelIdentity::new(
                participant,
                producer.binding_id(),
                producer.channel_id(),
            ),
            producer,
            coverage,
            max_contribution_bytes,
        })
    }

    pub const fn channel(&self) -> BackendChannelIdentity {
        self.channel
    }

    pub const fn producer(&self) -> &RuntimeFilterProducerContract {
        &self.producer
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn coverage(&self) -> &BackendCoverage {
        &self.coverage
    }

    pub const fn max_contribution_bytes(&self) -> usize {
        self.max_contribution_bytes
    }

    pub fn contract_digest(&self) -> [u8; 32] {
        match self.producer.contract() {
            RuntimeFilterExecutionContract::Membership(schema) => schema.digest(),
            RuntimeFilterExecutionContract::Ordered(contract) => contract.digest(),
        }
    }

    pub fn decode_contribution(
        &self,
        contribution: &RuntimeFilterContribution,
    ) -> Result<contribution::RuntimeFilterContribution, BackendInstallPolicyError> {
        if contribution.canonical_bytes().len() > self.max_contribution_bytes {
            return Err(BackendInstallPolicyError::ContributionTooLarge);
        }
        let (kind, expectation) = match self.producer.contract() {
            RuntimeFilterExecutionContract::Membership(schema) => (
                RuntimeFilterContributionKind::Membership,
                contribution::ContributionCodecExpectation::membership(
                    schema.data_type(),
                    schema.digest(),
                ),
            ),
            RuntimeFilterExecutionContract::Ordered(contract) => (
                RuntimeFilterContributionKind::OrderedBound,
                contribution::ContributionCodecExpectation::OrderedBound(contract),
            ),
        };
        if contribution.kind() != kind {
            return Err(BackendInstallPolicyError::ContributionKindMismatch);
        }
        let digest = self.contract_digest();
        if contribution.contract_digest() != digest {
            return Err(BackendInstallPolicyError::ContributionDigestMismatch);
        }
        contribution::decode_contribution(
            contribution.canonical_bytes(),
            &digest,
            expectation,
            self.max_contribution_bytes,
        )
        .map_err(BackendInstallPolicyError::ContributionDecodeFailed)
    }
}
