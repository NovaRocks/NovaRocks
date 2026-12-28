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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Materialized contribution compatibility with shared scan feedback.
use arrow::datatypes::DataType;
use novarocks_execution_types::feedback_domain::{
    RuntimeFilterFeedbackDomain, RuntimeFilterFeedbackDomainError,
};
use novarocks_execution_types::filter_domain::ContributionCodecError;
#[test]
fn utf8_view_feedback_uses_the_original_text_domain_bytes() {
    use crate::runtime_filter::contribution::{
        ContributionCodecExpectation, MembershipContributionEncodingOutcome,
        RuntimeFilterContribution, decode_contribution, encode_membership_contributions,
    };
    use crate::runtime_filter::{
        RuntimeFilterBindingId, RuntimeFilterChannelId, RuntimeFilterExecutionContract,
        RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics, RuntimeFilterProducerContract,
    };
    use arrow::array::{ArrayRef, StringViewArray};
    use std::sync::Arc;

    let input: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("Oslo Harbour"),
        None,
        Some("Brighton Marina"),
        Some("Oslo Harbour"),
    ]));
    let schema = RuntimeFilterMembershipSchema::new(
        &DataType::Utf8View,
        RuntimeFilterNullSemantics::NullSafeEqual,
    )
    .unwrap();
    let digest = schema.digest();
    let producer = RuntimeFilterProducerContract::membership(
        RuntimeFilterBindingId::new(7),
        RuntimeFilterChannelId::new(9),
        RuntimeFilterExecutionContract::Membership(schema),
    )
    .unwrap();
    let MembershipContributionEncodingOutcome::Contributions(contributions) =
        encode_membership_contributions(&producer, &input, 1024).unwrap()
    else {
        panic!("fixture fits the contribution budget");
    };
    let RuntimeFilterContribution::Membership(from_view) = decode_contribution(
        contributions[0].canonical_bytes(),
        &digest,
        ContributionCodecExpectation::membership(&DataType::Utf8, digest),
        1024,
    )
    .unwrap() else {
        panic!("a membership producer encodes a membership contribution");
    };
    let feedback = RuntimeFilterFeedbackDomain::Exact(from_view);
    let encoded = feedback.encode(1024).unwrap();
    assert_eq!(
        feedback.fingerprint(1024).unwrap(),
        [
            0x5e, 0xa6, 0xca, 0x62, 0xcf, 0xf6, 0x8f, 0xb2, 0xc3, 0x34, 0x79, 0xb9, 0xcc, 0xed,
            0x54, 0xc4, 0x70, 0x2b, 0x0d, 0xf7, 0x2c, 0x14, 0x5d, 0x02, 0xfd, 0x75, 0xdc, 0x0b,
            0xb5, 0xa1, 0x1e, 0xb0
        ],
    );
    assert_eq!(
        RuntimeFilterFeedbackDomain::decode(&encoded, &DataType::Utf8, 1024).unwrap(),
        feedback,
    );
    assert_eq!(
        RuntimeFilterFeedbackDomain::decode(&encoded, &DataType::Utf8View, 1024).unwrap(),
        feedback,
    );
    assert_eq!(
        RuntimeFilterFeedbackDomain::decode(&encoded, &DataType::BinaryView, 1024),
        Err(RuntimeFilterFeedbackDomainError::Contribution(
            ContributionCodecError::SchemaMismatch,
        )),
    );
}
