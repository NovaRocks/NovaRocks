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
use novarocks_memory::{CapacityError, ConstraintKind, ExceededMemoryLimit, Refusal};
use std::num::NonZeroU16;

/// A borrowed projection, not a new failure occurrence or a capacity grant.
#[derive(Clone, Copy, Debug)]
pub struct CapacityFailureProjection<'a>(&'a CapacityError);
impl<'a> CapacityFailureProjection<'a> {
    pub const fn new(cause: &'a CapacityError) -> Self {
        Self(cause)
    }
}
/// Retains the original generic capacity refusal at a caller boundary.
#[derive(Debug)]
pub struct CapacityFailure(pub CapacityError);

impl std::fmt::Display for CapacityFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}
impl std::error::Error for CapacityFailure {}
impl FailureProjection for CapacityFailure {
    fn failure_fact(&self) -> FailureFact {
        CapacityFailureProjection::new(&self.0).failure_fact()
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
pub struct GrowthFailure(pub novarocks_memory::GrowthError);

impl std::fmt::Display for GrowthFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use novarocks_memory::GrowthError;
        match self.0 {
            GrowthError::Exceeded(cause) => ExceededMemoryLimitFailure(cause).fmt(f),
            GrowthError::QueryLimit {
                requested,
                required_growth,
                allocated,
                limit,
            } => write!(
                f,
                "per-node query memory limit {limit} bytes refused target {requested} from {allocated} allocated bytes (delta {required_growth})"
            ),
            GrowthError::Unrepresentable => {
                f.write_str("memory growth exceeds signed accounting range")
            }
        }
    }
}
impl std::error::Error for GrowthFailure {}
impl novarocks_failure_types::OuterFailureProjection for GrowthFailure {}

impl FailureProjection for GrowthFailure {
    fn failure_fact(&self) -> FailureFact {
        use novarocks_memory::GrowthError;
        match self.0 {
            GrowthError::Exceeded(cause) => ExceededMemoryLimitFailure(cause).failure_fact(),
            GrowthError::QueryLimit {
                requested,
                required_growth,
                allocated,
                limit,
            } => FailureFact::new(
                FailureClass::Resource,
                memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
            )
            .with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Request),
                constraint_scope: Some(ResourceScope::Query),
                dimension: ResourceDimension::Bytes,
                requested: Some(requested),
                required_growth: Some(required_growth),
                limit: Some(limit),
                live: None,
                committed: u64::try_from(allocated).ok(),
            }),
            GrowthError::Unrepresentable => fact(FailureClass::Invariant, 6),
        }
    }
}

#[derive(Debug)]
pub struct CoverageFailure(pub novarocks_memory::lane::CoverageError);

impl std::fmt::Display for CoverageFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "memory source binding failed: {:?}", self.0)
    }
}
impl std::error::Error for CoverageFailure {}
impl novarocks_failure_types::OuterFailureProjection for CoverageFailure {}

impl FailureProjection for CoverageFailure {
    fn failure_fact(&self) -> FailureFact {
        use novarocks_memory::lane::CoverageError;
        match self.0 {
            CoverageError::RecordStoreExhausted { .. }
            | CoverageError::RecordStorageUnavailable => fact(FailureClass::Resource, 5),
            _ => fact(FailureClass::Invariant, 6),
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
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attempt_cause_projects_the_allocated_and_delta_from_the_original_report() {
        use novarocks_memory::{
            AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
            attribution::AttributingAllocator,
        };
        use std::{
            alloc::{GlobalAlloc, Layout, System},
            sync::Arc,
        };

        let limit = 1024;
        let manager = LocalMemoryManager::for_worker(8192, 0, limit).unwrap();
        let query = manager.open_query(ExternalRef::new(0, 1), None).unwrap();
        let attempt = Arc::new(AttemptMemoryLimit::new());
        let scope = query
            .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
            .unwrap();
        let allocator = AttributingAllocator::new(System);
        let mut growth = scope.growth();
        growth.set_bytes(512).unwrap();
        let layout = Layout::new::<[u8; 768]>();
        let allocation = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
        assert!(!allocation.is_null());
        let cause = scope.check_limit().unwrap_err();
        unsafe { allocator.dealloc(allocation, layout) };
        drop(growth);
        assert_eq!(scope.check_limit(), Err(cause));
        let projected = ExceededMemoryLimitFailure(cause).failure_fact();
        assert_eq!(projected.class(), FailureClass::Resource);
        assert_eq!(
            projected.reason(),
            memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
        );
        let resources = projected.resource().unwrap();
        assert_eq!(resources.constraint_scope, Some(ResourceScope::Query));
        assert_eq!(resources.committed, Some(512));
        assert_eq!(resources.requested, Some(776));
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
    fn growth_keeps_the_original_request_and_only_reports_the_positive_delta() {
        let manager = novarocks_memory::LocalMemoryManager::for_worker(64 << 20, 0, 1024).unwrap();
        let query = manager
            .open_query(novarocks_memory::ExternalRef::new(9, 1), None)
            .unwrap();
        let task = query
            .open_memory_scope(
                &std::sync::Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
                novarocks_memory::MemoryConsumer::Stage(1),
            )
            .unwrap();
        let mut held = task.growth();
        held.set_bytes(512).unwrap();
        let fact = GrowthFailure(held.set_bytes(1536).unwrap_err()).failure_fact();
        let resource = fact.resource().unwrap();
        assert_eq!(fact.class(), FailureClass::Resource);
        assert_eq!(resource.request_scope, Some(ResourceScope::Request));
        assert_eq!(resource.constraint_scope, Some(ResourceScope::Query));
        assert_eq!(resource.requested, Some(1536));
        assert_eq!(resource.required_growth, Some(1024));
        assert_eq!(resource.limit, Some(1024));
        assert_eq!(resource.committed, Some(512));
        assert_eq!(resource.live, None);
        assert_eq!(query.outstanding_growth_bytes(), 512);
        drop(held);
        assert_eq!(query.accounted_bytes(), 0);
    }
}
