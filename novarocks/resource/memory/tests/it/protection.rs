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

use std::num::NonZeroU32;

use novarocks_memory::protection::{
    EnforcedProtection, ExecutionHost, MeteredMemory, ProtectionEnforcement, ProtectionScope,
    QueryMemoryShareError, default_node_query_limit, derive_query_work_limit, enforced_protections,
};
use novarocks_memory::{AuthorityConfig, NodeQueryMemoryLimit};

#[test]
fn query_execution_projects_process_reserve_and_effective_node_query_quota() {
    let authority = AuthorityConfig::new(1_024, 768, 256);
    let quota = NodeQueryMemoryLimit::new(192, Some(100));
    let (protections, gaps) =
        enforced_protections(ExecutionHost::QueryExecution, &authority, Some(quota));

    assert_eq!(
        protections,
        [
            EnforcedProtection {
                scope: ProtectionScope::Process,
                metered: MeteredMemory::UntrackedHeadroom,
                enforcement: ProtectionEnforcement::ReserveOutsideGovernedCapacity,
                bytes: 256,
            },
            EnforcedProtection {
                scope: ProtectionScope::QueryOnProcess,
                metered: MeteredMemory::QueryWork,
                enforcement: ProtectionEnforcement::QueryGrowthCap,
                bytes: 100,
            },
        ],
    );
    assert_eq!(gaps.len(), 2);
    assert!(
        gaps.iter()
            .all(|gap| gap.scope == ProtectionScope::QueryAcrossProcesses)
    );
    assert_eq!(gaps[0].metered, MeteredMemory::QueryWork);
    assert!(gaps[0].recovery.contains("Work memory limit"));
    assert_eq!(gaps[1].metered, MeteredMemory::QueryWorkAndRevocable);
    assert!(gaps[1].recovery.contains("Work and revocable memory limit"));
    assert!(
        gaps.iter()
            .all(|gap| gap.recovery.contains("across execution processes"))
    );
}

#[test]
fn coordination_projects_process_reserve_and_cannot_claim_the_execution_quota() {
    let authority = AuthorityConfig::new(1_024, 768, 256);
    let quota = NodeQueryMemoryLimit::new(192, None);
    let (protections, gaps) =
        enforced_protections(ExecutionHost::Coordination, &authority, Some(quota));
    let (_, execution_gaps) =
        enforced_protections(ExecutionHost::QueryExecution, &authority, Some(quota));

    assert_eq!(
        protections,
        [EnforcedProtection {
            scope: ProtectionScope::Process,
            metered: MeteredMemory::UntrackedHeadroom,
            enforcement: ProtectionEnforcement::ReserveOutsideGovernedCapacity,
            bytes: 256,
        }],
    );
    assert_eq!(gaps.len(), 3);
    assert_eq!(gaps[0].scope, ProtectionScope::QueryOnProcess);
    assert_eq!(gaps[0].metered, MeteredMemory::QueryWork);
    assert!(gaps[0].recovery.contains("coordination work"));
    assert_eq!(&gaps[1..], execution_gaps);
}

#[test]
fn absent_node_query_quota_is_reported_without_inventing_a_limit() {
    let authority = AuthorityConfig::new(1_024, 768, 256);
    let (protections, gaps) = enforced_protections(ExecutionHost::QueryExecution, &authority, None);

    assert_eq!(protections.len(), 1);
    assert_eq!(protections[0].scope, ProtectionScope::Process);
    let node_gap = gaps
        .iter()
        .find(|gap| gap.scope == ProtectionScope::QueryOnProcess)
        .expect("missing execution quota must have a recovery condition");
    assert_eq!(node_gap.metered, MeteredMemory::QueryWork);
    assert!(node_gap.recovery.contains("process-local query ledger"));
}

#[test]
fn default_node_query_limit_rounds_down_one_quarter_of_governed_capacity() {
    for (capacity, expected) in [
        (536_870_912, 134_217_728),
        (101, 25),
        (4, 1),
        (u64::MAX, 4_611_686_018_427_387_903),
    ] {
        assert_eq!(default_node_query_limit(capacity).unwrap().get(), expected);
    }
    assert_eq!(
        default_node_query_limit(3),
        Err(QueryMemoryShareError::RoundsToZero)
    );
}

#[test]
fn calibrated_query_work_share_rounds_down_without_overflow() {
    let derive =
        |capacity, ratio| derive_query_work_limit(capacity, NonZeroU32::new(ratio).unwrap());
    assert_eq!(derive(101, 500_000).unwrap().get(), 50);
    assert_eq!(derive(u64::MAX, 1_000_000).unwrap().get(), u64::MAX);
    assert_eq!(derive(1, 500_000), Err(QueryMemoryShareError::RoundsToZero));
    assert_eq!(
        derive(101, 1_000_001),
        Err(QueryMemoryShareError::ExceedsCapacity)
    );
}
