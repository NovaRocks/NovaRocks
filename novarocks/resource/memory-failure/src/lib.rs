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

//! Memory-domain boundary projections over the dependency-free capacity core.
//!
//! Views borrow original causes and introduce no owner, capacity, allocation,
//! retry decision or authority. Applications retain the rich core cause and
//! delegate only its neutral projection here. Opaque account IDs grant no
//! knowledge of application scope.

use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, ResourceDimension, ResourceFacts,
    ResourceScope, domain, memory_reason,
};
use novarocks_memory::{
    CapacityError, ConstraintKind, ExceededMemoryLimit, Refusal, ShortageReceipt,
    WorkPublicationError,
};
use std::num::NonZeroU16;

/// A borrowed projection, not a new failure occurrence or a capacity grant.
#[derive(Clone, Copy, Debug)]
pub struct CapacityFailureProjection<'a>(&'a CapacityError);
impl<'a> CapacityFailureProjection<'a> {
    pub const fn new(cause: &'a CapacityError) -> Self {
        Self(cause)
    }
}
/// Projects the original refusal without asserting that a receipt is fresh.
#[derive(Clone, Copy, Debug)]
pub struct ShortageFailureProjection<'a>(&'a ShortageReceipt);
impl<'a> ShortageFailureProjection<'a> {
    pub const fn new(receipt: &'a ShortageReceipt) -> Self {
        Self(receipt)
    }
}

/// A post-production decision has no requested allocation size or
/// simultaneously observed physical live total.
#[derive(Clone, Copy, Debug)]
pub struct WorkPublicationFailureProjection<'a>(&'a WorkPublicationError);
impl<'a> WorkPublicationFailureProjection<'a> {
    pub const fn new(cause: &'a WorkPublicationError) -> Self {
        Self(cause)
    }
}

/// Keeps the typed cause with the original Task or independent Work owner.
#[derive(Debug)]
pub struct WorkPublicationFailure(pub WorkPublicationError);

impl std::fmt::Display for WorkPublicationFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}
impl std::error::Error for WorkPublicationFailure {}

impl FailureProjection for WorkPublicationFailure {
    fn failure_fact(&self) -> FailureFact {
        WorkPublicationFailureProjection::new(&self.0).failure_fact()
    }
}

impl FailureProjection for WorkPublicationFailureProjection<'_> {
    fn failure_fact(&self) -> FailureFact {
        match self.0 {
            WorkPublicationError::Capacity(CapacityError::QueryLimit(refusal)) => {
                let mut resources = refusal_facts(refusal);
                resources.request_scope = Some(ResourceScope::Query);
                resources.constraint_scope = Some(ResourceScope::Query);
                if refusal.requested == 0 {
                    resources.requested = None;
                    resources.required_growth = None;
                }
                fact(FailureClass::Resource, 1).with_resource(resources)
            }
            WorkPublicationError::Capacity(error) => {
                CapacityFailureProjection::new(error).failure_fact()
            }
            WorkPublicationError::BindingUnavailable => fact(FailureClass::Invariant, 6),
        }
    }
}

/// Resource facts from the first report to exceed a participation's limit.
#[derive(Debug)]
pub struct ExceededMemoryLimitFailure(pub ExceededMemoryLimit);

impl std::fmt::Display for ExceededMemoryLimitFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "per-node query memory limit {} bytes exceeded from {} previously allocated bytes (delta {})",
            self.0.limit_bytes, self.0.allocated_bytes, self.0.delta_bytes
        )
    }
}

impl std::error::Error for ExceededMemoryLimitFailure {}

impl FailureProjection for ExceededMemoryLimitFailure {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Resource,
            memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
        )
        .with_resource(ResourceFacts {
            request_scope: None,
            constraint_scope: Some(ResourceScope::Query),
            dimension: ResourceDimension::Bytes,
            requested: Some(self.0.delta_bytes),
            required_growth: None,
            limit: Some(self.0.limit_bytes),
            live: None,
            committed: u64::try_from(self.0.allocated_bytes).ok(),
        })
    }
}

#[derive(Debug)]
pub struct PooledFundingFailure(pub novarocks_memory::PooledFundingError);

impl std::fmt::Display for PooledFundingFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for PooledFundingFailure {}
impl novarocks_failure_types::OuterFailureProjection for PooledFundingFailure {}

impl FailureProjection for PooledFundingFailure {
    fn failure_fact(&self) -> FailureFact {
        use novarocks_memory::{PooledFundingError, PrepaidMemoryError, lane::CoverageError};
        match self.0 {
            PooledFundingError::Credit(PrepaidMemoryError::QueryLimit {
                requested,
                limit,
                allocated,
            }) => FailureFact::new(
                FailureClass::Resource,
                memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
            )
            .with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Request),
                constraint_scope: Some(ResourceScope::Query),
                dimension: ResourceDimension::Bytes,
                requested: Some(requested),
                required_growth: Some(requested),
                limit: Some(limit),
                live: None,
                committed: u64::try_from(allocated).ok(),
            }),
            PooledFundingError::Credit(PrepaidMemoryError::PoolFull) => {
                FailureFact::new(FailureClass::Resource, memory_reason::PREPAID_POOL_FULL)
            }
            PooledFundingError::Coverage(
                CoverageError::RecordStoreExhausted { .. }
                | CoverageError::RecordStorageUnavailable,
            ) => fact(FailureClass::Resource, 5),
            PooledFundingError::Closed => fact(FailureClass::Control, 4),
            PooledFundingError::Coverage(_)
            | PooledFundingError::WriterActive
            | PooledFundingError::UnfundedBacking { .. } => fact(FailureClass::Invariant, 6),
        }
    }
}

fn fact(class: FailureClass, code: u16) -> FailureFact {
    FailureFact::new(
        class,
        FailureReason::new(
            domain::MEMORY,
            NonZeroU16::new(code).expect("nonzero reason"),
        ),
    )
}
fn refusal_facts(refusal: &Refusal) -> ResourceFacts {
    ResourceFacts {
        request_scope: None,
        constraint_scope: (refusal.constraint_kind == ConstraintKind::ProcessCapacity)
            .then_some(ResourceScope::Process),
        dimension: ResourceDimension::Bytes,
        requested: Some(refusal.requested),
        required_growth: Some(refusal.required_growth),
        limit: Some(refusal.limit),
        live: None,
        committed: Some(refusal.committed),
    }
}
impl FailureProjection for CapacityFailureProjection<'_> {
    fn failure_fact(&self) -> FailureFact {
        match self.0 {
            CapacityError::NodeQueryLimit(refusal) => {
                FailureFact::new(FailureClass::Resource, memory_reason::NODE_QUERY_LIMIT)
                    .with_resource(ResourceFacts {
                        request_scope: Some(ResourceScope::Request),
                        constraint_scope: Some(ResourceScope::Query),
                        dimension: ResourceDimension::Bytes,
                        requested: Some(refusal.requested),
                        required_growth: Some(refusal.required_growth),
                        limit: Some(refusal.limit),
                        live: None,
                        committed: Some(refusal.committed),
                    })
            }
            CapacityError::QueryLimit(refusal) => {
                let mut resources = refusal_facts(refusal);
                if refusal.dimension == Some(novarocks_memory::LimitDimension::Work) {
                    resources.request_scope = Some(ResourceScope::Query);
                    resources.constraint_scope = Some(ResourceScope::Query);
                    if refusal.requested == 0 {
                        resources.requested = None;
                        resources.required_growth = None;
                    }
                }
                fact(FailureClass::Resource, 1).with_resource(resources)
            }
            CapacityError::ImpossibleRequest(refusal) => {
                fact(FailureClass::Resource, 2).with_resource(refusal_facts(refusal))
            }
            CapacityError::ShortageCandidate(refusal) => {
                fact(FailureClass::Resource, 3).with_resource(refusal_facts(refusal))
            }
            CapacityError::Closed { .. } => fact(FailureClass::Control, 4),
            CapacityError::MetadataExhausted { limit, .. } => fact(FailureClass::Resource, 5)
                .with_resource(ResourceFacts {
                    request_scope: None,
                    constraint_scope: Some(ResourceScope::Process),
                    dimension: ResourceDimension::Items,
                    requested: None,
                    required_growth: None,
                    limit: Some(*limit),
                    live: None,
                    committed: None,
                }),
            CapacityError::Invalid { .. } => fact(FailureClass::Invariant, 6),
        }
    }
}
impl FailureProjection for ShortageFailureProjection<'_> {
    fn failure_fact(&self) -> FailureFact {
        fact(FailureClass::Resource, 7).with_resource(refusal_facts(&self.0.refusal))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_refusal_is_distinct_from_a_private_work_refusal() {
        let cause = CapacityError::NodeQueryLimit(novarocks_memory::NodeQueryRefusal {
            query: novarocks_memory::ExternalRef::from_u128(11),
            account: novarocks_memory::AccountId::new(12),
            requested: 60,
            required_growth: 60,
            committed: 60,
            limit: 100,
        });
        let fact = CapacityFailureProjection::new(&cause).failure_fact();
        assert_eq!(fact.reason(), memory_reason::NODE_QUERY_LIMIT);
        assert_eq!(fact.class(), FailureClass::Resource);
        let facts = fact.resource().unwrap();
        assert_eq!(facts.request_scope, Some(ResourceScope::Request));
        assert_eq!(facts.constraint_scope, Some(ResourceScope::Query));
        assert_eq!(
            (facts.requested, facts.required_growth),
            (Some(60), Some(60))
        );
        assert_eq!((facts.committed, facts.limit), (Some(60), Some(100)));
        assert_eq!(facts.live, None);
    }

    #[test]
    fn ordinary_publication_reports_known_query_commitment_without_fabricated_bytes() {
        use novarocks_memory::{
            AuthorityConfig, ExternalRef, MemoryAuthority, attribution::AttributingAllocator,
        };
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::num::NonZeroU64;

        let authority =
            MemoryAuthority::new(AuthorityConfig::new(1 << 26, 1 << 25, 1 << 25)).unwrap();
        let limit = 1024;
        let work = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
            .unwrap();
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::new::<[u8; 2048]>();
        // SAFETY: the test returns this allocation exactly once with its layout.
        let allocation = work
            .run_work_scope(|| unsafe { allocator.alloc(layout) })
            .unwrap();
        assert!(!allocation.is_null());
        let committed = work.work_committed_bytes().unwrap();
        let cause = WorkPublicationError::Capacity(work.check_work_publication().unwrap_err());
        // SAFETY: allocation is owned by this test and uses the original layout.
        unsafe { allocator.dealloc(allocation, layout) };
        assert!(committed > limit);
        let projected = WorkPublicationFailureProjection::new(&cause).failure_fact();
        assert_eq!(projected.class(), FailureClass::Resource);
        let resources = projected.resource().unwrap();
        assert_eq!(resources.constraint_scope, Some(ResourceScope::Query));
        assert_eq!(resources.committed, Some(committed));
        assert_eq!(resources.requested, None);
        assert_eq!(resources.required_growth, None);
        assert_eq!(resources.live, None);
    }

    #[test]
    fn metadata_limit_preserves_known_limit_without_inventing_live_usage() {
        let cause = CapacityError::MetadataExhausted {
            registry: novarocks_memory::MetadataRegistryLabel::Accounts,
            limit: 7,
        };
        let projected = CapacityFailureProjection::new(&cause).failure_fact();
        let resource = projected.resource().unwrap();
        assert_eq!(resource.limit, Some(7));
        assert_eq!(resource.requested, None);
        assert_eq!(resource.committed, None);
        assert_eq!(resource.live, None);
    }
    #[test]
    fn invalid_source_diagnostic_does_not_become_a_capacity_refusal() {
        let cause = CapacityError::Invalid {
            detail: "process ran out of memory",
        };
        let projected = CapacityFailureProjection::new(&cause).failure_fact();
        assert_eq!(projected.class(), FailureClass::Invariant);
        assert_eq!(projected.reason().code(), 6);
    }
    #[test]
    fn refusal_measurements_survive_projection_without_guessing_account_scope() {
        use novarocks_memory::{
            AccountKind, AuthorityConfig, ExternalRef, LimitDimension, MemoryAuthority,
            RequestOutcome,
        };
        const MIB: u64 = 1024 * 1024;
        let authority =
            MemoryAuthority::new(AuthorityConfig::new(128 * MIB, 96 * MIB, 32 * MIB)).unwrap();
        let group = authority
            .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
            .unwrap();
        group.install_policy(20 * MIB, LimitDimension::ResourceGroup);
        let work = group
            .create_child(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        let RequestOutcome::Granted(held) = authority.request_domain_for_scope(&work, 11 * MIB, 64)
        else {
            panic!("fixture did not acquire its original funding");
        };
        let RequestOutcome::SharedShortage(receipt) =
            authority.request_domain_for_scope(&work, 17 * MIB, 64)
        else {
            panic!("fixture did not produce a resource group shortage");
        };
        assert_eq!(receipt.refusal.constraint_account, group.id());
        let cause = CapacityError::ShortageCandidate(receipt.refusal.clone());
        let fact = CapacityFailureProjection::new(&cause).failure_fact();
        let resource = fact.resource().unwrap();
        assert_eq!(fact.class(), FailureClass::Resource);
        assert_eq!(resource.request_scope, None);
        assert_eq!(resource.constraint_scope, None);
        assert_eq!(resource.requested, Some(17 * MIB));
        assert_eq!(
            resource.required_growth,
            Some(receipt.refusal.required_growth)
        );
        assert_eq!(resource.limit, Some(20 * MIB));
        assert_eq!(resource.committed, Some(receipt.refusal.committed));
        held.stop_producing().unwrap();
        assert_eq!(resource.live, None);
    }
}
