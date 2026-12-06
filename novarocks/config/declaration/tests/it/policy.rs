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

use novarocks_config_declaration::{
    Component, ConstraintKind, Impact, Policy, ProtectionMetric, ProtectionMode, ProtectionOffer,
    ProtectionRequest, ProtectionScope, ProtectionVerdict, Recovery, UnavailableProtection,
    classify_unlisted, judge,
};

const LIMIT: ProtectionRequest = ProtectionRequest {
    scope: ProtectionScope::WholeQuery,
    metric: ProtectionMetric::UserMemory,
    mode: ProtectionMode::NonTaskRetryWithoutOvercommit,
    kind: ConstraintKind::MaximumUse,
};

const GAP: UnavailableProtection = UnavailableProtection {
    constraint: LIMIT,
    owner: Component {
        name: "memory-owner",
        issue: None,
    },
    recovery: Recovery("Provide whole-query accounting"),
};

#[test]
fn only_performance_and_observability_can_be_accepted_without_effect() {
    for (class, impact) in [
        ("io.trino.sql.CompilerConfig", Impact::Performance),
        ("io.trino.event.EventListenerConfig", Impact::Observability),
    ] {
        let (policy, _) = classify_unlisted(class);
        assert_eq!(policy, Policy::AcceptedNoEffect(impact));
        assert!(policy.is_valid());
    }
    assert_eq!(
        classify_unlisted("io.trino.security.AccessControlConfig").0,
        Policy::Unsupported(Impact::Security)
    );
    assert!(!Policy::AcceptedNoEffect(Impact::Security).is_valid());
}

#[test]
fn maximum_use_requires_the_same_accounting_and_nonweaker_limit() {
    for (constraint, bytes, satisfied) in [
        (LIMIT, 80, true),
        (LIMIT, 100, true),
        (LIMIT, 120, false),
        (
            ProtectionRequest {
                mode: ProtectionMode::All,
                ..LIMIT
            },
            100,
            true,
        ),
        (
            ProtectionRequest {
                mode: ProtectionMode::TaskRetry,
                ..LIMIT
            },
            100,
            false,
        ),
        (
            ProtectionRequest {
                scope: ProtectionScope::PerNode,
                ..LIMIT
            },
            100,
            false,
        ),
        (
            ProtectionRequest {
                metric: ProtectionMetric::TotalMemory,
                ..LIMIT
            },
            100,
            false,
        ),
    ] {
        let offer = ProtectionOffer { constraint, bytes };
        assert_eq!(
            judge(LIMIT, Some(100), &[offer], GAP),
            if satisfied {
                ProtectionVerdict::Satisfied(offer)
            } else {
                ProtectionVerdict::Unavailable(GAP)
            },
        );
    }
}

#[test]
fn minimum_reserve_rejects_a_smaller_offer() {
    let request = ProtectionRequest {
        scope: ProtectionScope::PerNode,
        metric: ProtectionMetric::UntrackedMemoryReserve,
        mode: ProtectionMode::All,
        kind: ConstraintKind::MinimumReserve,
    };
    let gap = UnavailableProtection {
        constraint: request,
        ..GAP
    };
    let small = ProtectionOffer {
        constraint: request,
        bytes: 10,
    };
    let large = ProtectionOffer {
        constraint: request,
        bytes: 20,
    };
    assert_eq!(
        judge(request, Some(15), &[small], gap),
        ProtectionVerdict::Unavailable(gap)
    );
    assert_eq!(
        judge(request, Some(15), &[small, large], gap),
        ProtectionVerdict::Satisfied(large)
    );
}
