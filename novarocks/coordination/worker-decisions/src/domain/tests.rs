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

//! Scalar and split progression under the original owner.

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
    let one = novarocks_execution_types::SplitSequence::new(1).unwrap();
    let two = novarocks_execution_types::SplitSequence::new(2).unwrap();
    let d = SplitWatermark::empty();
    let offer = SplitOffer::Batch {
        first: one,
        last: two,
        no_more: false,
    };
    assert_eq!(d.classify_offer(offer), DomainProgression::Apply);
    let d = d.apply_offer(offer);
    assert_eq!(d.classify_offer(offer), DomainProgression::Idempotent);
    assert_eq!(d.classify_offer(SplitOffer::Seal), DomainProgression::Apply);
    assert_eq!(
        d.apply_offer(SplitOffer::Seal).classify_offer(offer),
        DomainProgression::Idempotent
    );
}
