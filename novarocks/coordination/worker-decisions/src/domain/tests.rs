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

//! Compare private committed maps with the state restored after a partial projection.

use super::*;
#[test]
fn scalar_replay_older_and_seal_are_independent() {
    let a = ContentFingerprint::from_bytes([1; 16]);
    let b = ContentFingerprint::from_bytes([2; 16]);
    let d = ScalarDomain::empty().apply(DomainVersion::FIRST, a);
    assert_eq!(
        d.classify(DomainVersion::FIRST, a),
        DomainProgression::Idempotent
    );
    assert_eq!(
        d.classify(DomainVersion::FIRST, b),
        DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
    );
}
#[test]
fn credential_equality_is_bound_to_the_exact_installed_resource() {
    let state = CredentialState {
        credential_domain_id: CredentialDomainId::new(3),
        epoch: CredentialEpoch::FIRST,
        resource: 7,
    };
    let input = CredentialInput {
        credential_domain_id: state.credential_domain_id,
        epoch: state.epoch,
        current_resource: 7,
        replacement_resource: 8,
        same_material: true,
    };
    assert_eq!(state.classify(input), DomainProgression::Idempotent);
    assert_eq!(
        state.classify(CredentialInput {
            current_resource: 9,
            ..input
        }),
        DomainProgression::Conflict(DomainConflict::UnknownMember)
    );
    assert_eq!(
        state.classify(CredentialInput {
            same_material: false,
            ..input
        }),
        DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
    );
    assert_eq!(
        state.classify(CredentialInput {
            epoch: CredentialEpoch::new(2).unwrap(),
            same_material: false,
            ..input
        }),
        DomainProgression::Apply
    );
    assert_eq!(
        state.classify(CredentialInput {
            epoch: CredentialEpoch::new(3).unwrap(),
            ..input
        }),
        DomainProgression::Conflict(DomainConflict::Gap)
    );
}
#[test]
fn split_watermarks_do_not_hash_replayed_payloads() {
    let one = SplitSequence::new(1).unwrap();
    let two = SplitSequence::new(2).unwrap();
    let d = AcceptedSplitWatermark::default();
    let offer = SplitOffer::Batch {
        first: one,
        last: two,
        no_more: false,
    };
    assert_eq!(d.classify(offer), DomainProgression::Apply);
    let d = d.apply(offer);
    assert_eq!(d.classify(offer), DomainProgression::Idempotent);
    assert_eq!(d.classify(SplitOffer::Seal), DomainProgression::Apply);
    assert_eq!(
        d.apply(SplitOffer::Seal).classify(offer),
        DomainProgression::Idempotent
    );
}
#[test]
fn incremental_domain_projection_matches_single_step_and_builds_final_receipts() {
    let node = PlanNodeId::new(1).unwrap();
    let a = ExchangeEdgeId::new(1).unwrap();
    let b = ExchangeEdgeId::new(2).unwrap();
    let original = TaskDomains::new([node], [a, b], []);
    let updates = vec![
        TaskDomainInput::Split {
            node,
            offer: SplitOffer::Batch {
                first: SplitSequence::new(1).unwrap(),
                last: SplitSequence::new(3).unwrap(),
                no_more: false,
            },
        },
        TaskDomainInput::Open {
            version: EdgeOpenVersion::new(1).unwrap(),
            edges: vec![a, b],
        },
        TaskDomainInput::Split {
            node,
            offer: SplitOffer::Seal,
        },
    ];
    let mut expected = original.clone();
    let expected_progressions: Vec<_> = updates
        .iter()
        .map(|update| expected.apply(update).unwrap())
        .collect();
    let expected_receipts: Vec<_> = updates
        .iter()
        .zip(&expected_progressions)
        .map(|(update, progression)| expected.receipt(update, *progression, None))
        .collect();
    let mut transaction = TaskDomainTransaction::new(original, updates);
    transaction.project().unwrap();
    assert_eq!(transaction.progressions().as_ref(), &expected_progressions);
    assert!(!transaction.can_commit(&[None; 2]));
    let (actual, receipts, applied) = transaction.commit(vec![None; 3]);
    assert!(applied);
    assert_eq!(receipts, expected_receipts);
    assert_eq!(actual.splits, expected.splits);
    assert_eq!(actual.edges, expected.edges);
}
#[test]
fn failed_projection_and_host_failure_restore_every_touched_domain_without_cloning_owner_maps() {
    let node = PlanNodeId::new(1).unwrap();
    let a = ExchangeEdgeId::new(1).unwrap();
    let b = ExchangeEdgeId::new(2).unwrap();
    let mut original = TaskDomains::new([node], [a, b], []);
    original
        .apply(&TaskDomainInput::Split {
            node,
            offer: SplitOffer::Batch {
                first: SplitSequence::new(1).unwrap(),
                last: SplitSequence::new(2).unwrap(),
                no_more: false,
            },
        })
        .unwrap();
    // This is a previously committed request, outside the new journal.
    for fail_during_projection in [false, true] {
        let mut updates = vec![
            TaskDomainInput::Split {
                node,
                offer: SplitOffer::Seal,
            },
            TaskDomainInput::Open {
                version: EdgeOpenVersion::new(1).unwrap(),
                edges: vec![a, b],
            },
        ];
        if fail_during_projection {
            updates.push(TaskDomainInput::Open {
                version: EdgeOpenVersion::new(2).unwrap(),
                edges: vec![a],
            });
        }
        let mut transaction = TaskDomainTransaction::new(original.clone(), updates);
        let first = transaction.project();
        if fail_during_projection {
            assert_eq!(first, Err(DomainConflict::SameTokenDifferentContent));
        } else {
            first.unwrap();
            assert!(transaction.can_commit(&[None; 2]));
        }
        let restored = transaction.rollback();
        assert_eq!(restored.splits, original.splits);
        assert_eq!(restored.edges, original.edges);
        assert_eq!(restored.dynamic_filter, original.dynamic_filter);
        assert_eq!(restored.closed_destinations, original.closed_destinations);
    }
}
