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

use super::*;
use crate::{AuthorityConfig, ExternalRef, MemoryAuthority};

fn authority() -> MemoryAuthority {
    let mut config = AuthorityConfig::new(32 << 20, 32 << 20, 0);
    config.max_accounts = 128;
    config.max_active_owners = 64;
    config.metadata_budget_bytes = 256 * 1024;
    MemoryAuthority::new(config).unwrap()
}

fn work(authority: &MemoryAuthority) -> Account {
    authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(8 << 20).unwrap())
        .unwrap()
}

#[test]
fn coverage_fault_refuses_nested_entry_through_the_original_decision() {
    let authority = authority();
    let original = work(&authority);
    let commitment = original.require_work_budget().unwrap().commitment.get();
    original
        .run_work_scope_with_boundaries(|scope| {
            let active = authority.activity_version();
            assert!(
                !commitment.seal_cleanup_entry(),
                "live outer scope pins retirement"
            );
            assert!(!scope.boundary().closed);
            commitment.flag_coverage();
            assert!(
                !commitment.is_closed(),
                "coverage is a separate atomic condition"
            );
            assert!(scope.boundary().closed);
            let error = original
                .run_work_scope(|| panic!("uncovered Work must not run"))
                .unwrap_err();
            assert!(matches!(
                error,
                WorkPublicationError::Capacity(CapacityError::Invalid {
                    detail: "ordinary Work attribution did not cover backing growth"
                })
            ));
            assert_eq!(scope.failure(), error);
            assert_eq!(authority.activity_version(), active);
        })
        .unwrap();
}

#[test]
fn same_work_reuses_activity_but_other_work_and_cleanup_enter() {
    let authority = authority();
    let original = work(&authority);
    let sibling = work(&authority);
    let cleanup = original.work_cleanup_binding().unwrap();
    let before = authority.shared.work_authority.activity_epoch();

    original
        .run_work_scope(|| {
            let active = authority.shared.work_authority.activity_epoch();
            assert_eq!(active, before + 1);
            original
                .run_work_scope(|| {
                    assert_eq!(authority.shared.work_authority.activity_epoch(), active)
                })
                .unwrap();
            sibling
                .run_work_scope(|| {
                    assert_eq!(authority.shared.work_authority.activity_epoch(), active + 1);
                    original
                        .run_work_scope(|| {
                            assert_eq!(authority.shared.work_authority.activity_epoch(), active + 2)
                        })
                        .unwrap();
                })
                .unwrap();
            assert_eq!(authority.shared.work_authority.activity_epoch(), active + 4);

            let before_cleanup = authority.shared.work_authority.activity_epoch();
            cleanup
                .run(|| {
                    assert_eq!(
                        authority.shared.work_authority.activity_epoch(),
                        before_cleanup + 1
                    );
                    cleanup
                        .run(|| {
                            assert_eq!(
                                authority.shared.work_authority.activity_epoch(),
                                before_cleanup + 2
                            )
                        })
                        .unwrap();
                    assert_eq!(
                        authority.shared.work_authority.activity_epoch(),
                        before_cleanup + 3
                    );
                    original
                        .run_work_scope(|| {
                            assert_eq!(
                                authority.shared.work_authority.activity_epoch(),
                                before_cleanup + 4
                            )
                        })
                        .unwrap();
                })
                .unwrap();
            assert_eq!(
                authority.shared.work_authority.activity_epoch(),
                before_cleanup + 6
            );
        })
        .unwrap();
    assert_eq!(
        authority.shared.work_authority.activity_epoch(),
        before + 12
    );
}
