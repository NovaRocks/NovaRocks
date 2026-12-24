//! Worker-owned runtime-filter fixtures.
//!
//! These fixtures intentionally build only Execution contracts and canonical
//! contributions. They neither call a Coordinator compiler nor borrow Core's
//! runtime-filter test support.

use std::sync::Arc;

use arrow::datatypes::DataType;
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    RuntimeFilterBindingId, RuntimeFilterChannelId, RuntimeFilterConsumerContract,
    RuntimeFilterContribution, RuntimeFilterContributionKind, RuntimeFilterExecutionContract,
    RuntimeFilterLateApplyGranularity, RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
    RuntimeFilterProducerContract, contribution,
};

use crate::runtime_filter::domain::{
    BackendCoverage, BackendCoverageWitnessId, BackendParticipantIdentity,
};

pub struct WorkerRuntimeFilterFixture {
    identity: BackendParticipantIdentity,
    producer_contract: RuntimeFilterProducerContract,
    coverage: BackendCoverage,
    membership_contribution: RuntimeFilterContribution,
}

impl WorkerRuntimeFilterFixture {
    pub fn membership() -> Self {
        let schema = RuntimeFilterMembershipSchema::new(
            &DataType::Int64,
            RuntimeFilterNullSemantics::NeverMatches,
        )
        .expect("Int64 membership schema is supported");
        let contract = RuntimeFilterExecutionContract::Membership(schema.clone());
        let producer_contract = RuntimeFilterProducerContract::membership(
            RuntimeFilterBindingId::new(7),
            RuntimeFilterChannelId::new(11),
            contract,
        )
        .expect("membership producer contract is valid");
        let domain = contribution::ValueDomainDelta::new(
            contribution::MembershipValues::int64([3, 9]),
            false,
        );
        let encoded = contribution::encode_contribution(
            &contribution::RuntimeFilterContribution::membership(domain),
            contribution::ContributionCodecExpectation::membership(
                schema.data_type(),
                schema.digest(),
            ),
            1024,
        )
        .expect("fixture contribution fits its budget");
        Self {
            identity: BackendParticipantIdentity::new(UniqueId::new(17, 19), 23),
            producer_contract,
            coverage: BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            membership_contribution: RuntimeFilterContribution::new(
                RuntimeFilterContributionKind::Membership,
                *encoded.schema_digest(),
                encoded.into_parts().1,
            ),
        }
    }

    pub const fn identity(&self) -> BackendParticipantIdentity {
        self.identity
    }

    pub fn producer_contract(&self) -> RuntimeFilterProducerContract {
        self.producer_contract.clone()
    }

    pub fn coverage(&self) -> BackendCoverage {
        self.coverage.clone()
    }

    pub fn membership_contribution(&self) -> RuntimeFilterContribution {
        self.membership_contribution.clone()
    }

    pub fn membership_contribution_with_values(
        &self,
        values: impl IntoIterator<Item = i64>,
    ) -> RuntimeFilterContribution {
        let RuntimeFilterExecutionContract::Membership(schema) = self.producer_contract.contract()
        else {
            panic!("membership fixture must use a membership contract")
        };
        let encoded = contribution::encode_contribution(
            &contribution::RuntimeFilterContribution::membership(
                contribution::ValueDomainDelta::new(
                    contribution::MembershipValues::int64(values),
                    false,
                ),
            ),
            contribution::ContributionCodecExpectation::membership(
                schema.data_type(),
                schema.digest(),
            ),
            1024,
        )
        .expect("fixture contribution fits its budget");
        RuntimeFilterContribution::new(
            RuntimeFilterContributionKind::Membership,
            *encoded.schema_digest(),
            encoded.into_parts().1,
        )
    }

    pub fn contribution_with_digest(&self, digest: [u8; 32]) -> RuntimeFilterContribution {
        RuntimeFilterContribution::from_shared(
            RuntimeFilterContributionKind::Membership,
            digest,
            self.membership_contribution.canonical_bytes().clone(),
        )
    }
}

/// One ascending Int64 bound with a live consumer.
pub struct OrderedRuntimeFilterFixture {
    order: Arc<contribution::RuntimeOrderContract>,
}

impl OrderedRuntimeFilterFixture {
    pub fn ascending_int64() -> Self {
        Self {
            order: Arc::new(contribution::RuntimeOrderContract::new(
                [contribution::RuntimeOrderKey::new(DataType::Int64)],
                [0xA1; 32],
            )),
        }
    }

    pub fn order(&self) -> &contribution::RuntimeOrderContract {
        &self.order
    }

    pub fn contract(&self) -> RuntimeFilterExecutionContract {
        RuntimeFilterExecutionContract::Ordered(Arc::clone(&self.order).into())
    }

    pub fn producer_contract(&self) -> RuntimeFilterProducerContract {
        RuntimeFilterProducerContract::ordered_bound(
            RuntimeFilterBindingId::new(7),
            RuntimeFilterChannelId::new(11),
            self.contract(),
        )
        .expect("ordered producer contract is valid")
    }

    pub fn consumer_contract(&self) -> RuntimeFilterConsumerContract {
        RuntimeFilterConsumerContract::ordered_live(
            RuntimeFilterBindingId::new(71),
            RuntimeFilterChannelId::new(11),
            RuntimeFilterLateApplyGranularity::Batch,
            self.contract(),
        )
        .expect("ordered consumer contract is valid")
    }

    pub fn update(&self, bound: i64) -> RuntimeFilterContribution {
        let update = contribution::OrderedBoundUpdate::try_new(
            &self.order,
            contribution::OrderedTuple::new([Some(contribution::OrderedScalar::Int64(bound))]),
        )
        .expect("the bound matches its order contract");
        let encoded = contribution::encode_contribution(
            &contribution::RuntimeFilterContribution::ordered_bound(update),
            contribution::ContributionCodecExpectation::OrderedBound(&self.order),
            1024,
        )
        .expect("fixture contribution fits its budget");
        RuntimeFilterContribution::new(
            RuntimeFilterContributionKind::OrderedBound,
            *encoded.schema_digest(),
            encoded.into_parts().1,
        )
    }
}
