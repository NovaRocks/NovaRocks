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

use std::sync::Arc;

use super::*;
use crate::runtime_filter::{
    RuntimeFilterBindingId, RuntimeFilterChannelId, RuntimeFilterExecutionContract,
    RuntimeFilterMembershipSchema, RuntimeFilterProducerContract,
};
use arrow::array::{ArrayRef, Int32Array};
use arrow::datatypes::DataType;

#[test]
fn membership_size_matches_canonical_bytes_without_visiting_existing_keys() {
    let fixtures = [
        (MembershipValues::int32([1, 2, 1]), 2, 0),
        (MembershipValues::utf8(["", "å", "abc", "abc"]), 3, 5),
        (
            MembershipValues::timestamp(TimeUnit::Microsecond, Some("UTC"), [1, 3]),
            2,
            0,
        ),
        (
            MembershipValues::timestamp(TimeUnit::Second, None::<String>, [1, 3]),
            2,
            0,
        ),
        (MembershipValues::decimal128(18, 3, [1, 5]).unwrap(), 2, 0),
        (
            MembershipValues::Temporal {
                carrier_width: 14,
                values: BTreeSet::from([[0; 12], [1; 12]]),
            },
            2,
            0,
        ),
    ];
    for (values, count, utf8_bytes) in fixtures {
        let values_len = values.encoded_len_for_count(count, utf8_bytes).unwrap();
        let encoded_len = value_domain_encoded_len(values_len).unwrap();
        for contains_null in [false, true] {
            let domain = ValueDomainDelta::new(values.clone(), contains_null);
            assert_eq!(
                encode_value_domain(&domain, encoded_len).unwrap().len(),
                encoded_len
            );
            assert_eq!(
                encode_value_domain(&domain, encoded_len - 1),
                Err(ContributionCodecError::EncodedSizeExceeded),
            );
        }
    }
    assert_eq!(
        MembershipValues::int64([]).encoded_len_for_count(usize::MAX, 0),
        Err(ContributionSizeError::SizeOverflow),
    );
}

/// Frozen NRFC header/tuple framing is independent of the shared visitor.
#[test]
fn ordered_topn_owned_borrowed_codec_keeps_literal_utf8_frames_and_exact_size() {
    let contract = RuntimeOrderContract::new([RuntimeOrderKey::new(DataType::Utf8)], [7; 32]);
    for value in [None, Some(""), Some("a\0"), Some("海港")] {
        let mut body = 1_u64.to_be_bytes().to_vec();
        match value {
            None => body.push(0),
            Some(value) => {
                body.push(1);
                body.extend_from_slice(&(value.len() as u64).to_be_bytes());
                body.extend_from_slice(value.as_bytes());
            }
        }
        let mut expected = b"NRFC\0\x01\x02\0".to_vec();
        expected.extend_from_slice(&[7; 32]);
        expected.extend_from_slice(&(body.len() as u64).to_be_bytes());
        expected.extend_from_slice(&body);
        let tuple = OrderedTupleRef::Single(value.map(OrderedScalarRef::Utf8));
        assert_eq!(
            borrowed_ordered_bound_encoded_len(tuple, &contract, &LegacyOrderControl),
            Ok(expected.len())
        );
        let mut actual = Vec::new();
        visit_borrowed_ordered_bound(
            tuple,
            &contract,
            expected.len(),
            &LegacyOrderControl,
            |part| {
                actual.extend_from_slice(part);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(actual, expected);
        let owned = OrderedTuple::new([value.map(|value| OrderedScalar::Utf8(value.into()))]);
        let update = OrderedBoundUpdate::try_new(&contract, owned).unwrap();
        let encoded = encode_contribution(
            &RuntimeFilterContribution::OrderedBound(update),
            ContributionCodecExpectation::OrderedBound(&contract),
            expected.len(),
        )
        .unwrap();
        assert_eq!(encoded.payload(), expected);
        let mut called = false;
        assert_eq!(
            visit_borrowed_ordered_bound(
                tuple,
                &contract,
                expected.len() - 1,
                &LegacyOrderControl,
                |_| {
                    called = true;
                    Ok(())
                }
            ),
            Err(ControlledContributionCodecError::Codec(
                ContributionCodecError::EncodedSizeExceeded
            ))
        );
        assert!(!called, "size refusal must precede the actual sink");
    }
}

#[test]
fn ordered_topn_owned_borrowed_codec_bounds_control_and_retains_sink_refusal() {
    use novarocks_functions::{KernelEvaluationControl, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK};
    use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};
    struct Control(AtomicU32);
    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
            let total = self.0.fetch_add(units, AtomicOrdering::Relaxed) + units;
            if total >= 2 * MAX_UNOBSERVED_KERNEL_WORK {
                Err(KernelFailure::Cancelled)
            } else {
                Ok(())
            }
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            panic!("codec visitor never waits")
        }
    }
    let text = "x".repeat(1 << 20);
    let contract = RuntimeOrderContract::new([RuntimeOrderKey::new(DataType::Utf8)], [5; 32]);
    let tuple = OrderedTupleRef::Single(Some(OrderedScalarRef::Utf8(&text)));
    let control = Control(AtomicU32::new(0));
    assert_eq!(
        borrowed_ordered_bound_encoded_len(tuple, &contract, &control),
        Err(ControlledContributionCodecError::Kernel(
            KernelFailure::Cancelled
        ))
    );
    assert!(control.0.load(AtomicOrdering::Relaxed) < 4 * MAX_UNOBSERVED_KERNEL_WORK);
    let tuple = OrderedTupleRef::Single(Some(OrderedScalarRef::Utf8("m")));
    let size = borrowed_ordered_bound_encoded_len(tuple, &contract, &LegacyOrderControl).unwrap();
    let mut calls = 0;
    let failure = visit_borrowed_ordered_bound(tuple, &contract, size, &LegacyOrderControl, |_| {
        calls += 1;
        Err(ControlledContributionCodecError::Kernel(
            KernelFailure::ResourceExhausted,
        ))
    });
    assert_eq!(
        failure,
        Err(ControlledContributionCodecError::Kernel(
            KernelFailure::ResourceExhausted
        ))
    );
    assert_eq!(calls, 1, "a failed sink must not be called again");
    assert_eq!(
        borrowed_ordered_bound_encoded_len(
            OrderedTupleRef::Single(Some(OrderedScalarRef::Int64(7))),
            &contract,
            &LegacyOrderControl
        ),
        Err(ControlledContributionCodecError::Codec(
            ContributionCodecError::SchemaMismatch
        ))
    );
}

/// Owner-local contract checks: std byte ordering is the independent
/// oracle; declared strings need no service, timer, thread or cleanup.
#[test]
fn ordered_topn_owned_borrowed_utf8_matches_legacy_and_byte_oracle() {
    let boundary_prefix = "x".repeat(novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK as usize);
    let values = [
        None,
        Some(String::new()),
        Some("a".to_string()),
        Some("a\0".to_string()),
        Some("é".to_string()),
        Some("海港".to_string()),
        Some(boundary_prefix.clone()),
        Some(format!("{boundary_prefix}a")),
        Some(format!("{boundary_prefix}b")),
    ];
    for direction in [
        RuntimeOrderSortDirection::Ascending,
        RuntimeOrderSortDirection::Descending,
    ] {
        for null_order in [RuntimeOrderNullOrder::First, RuntimeOrderNullOrder::Last] {
            let contract = RuntimeOrderContract::new(
                [RuntimeOrderKey::with_order(
                    DataType::Utf8,
                    direction,
                    null_order,
                )],
                [7; 32],
            );
            for left in &values {
                for right in &values {
                    let expected = match (left, right) {
                        (None, None) => Ordering::Equal,
                        (None, Some(_)) => {
                            if null_order == RuntimeOrderNullOrder::First {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            }
                        }
                        (Some(_), None) => {
                            if null_order == RuntimeOrderNullOrder::First {
                                Ordering::Greater
                            } else {
                                Ordering::Less
                            }
                        }
                        (Some(left), Some(right)) => {
                            let ordering = left.as_bytes().cmp(right.as_bytes());
                            if direction == RuntimeOrderSortDirection::Descending {
                                ordering.reverse()
                            } else {
                                ordering
                            }
                        }
                    };
                    let owned_left = OrderedTuple::new([left.clone().map(OrderedScalar::Utf8)]);
                    let owned_right = OrderedTuple::new([right.clone().map(OrderedScalar::Utf8)]);
                    assert_eq!(contract.compare(&owned_left, &owned_right), Ok(expected));
                    assert_eq!(
                        contract.compare_borrowed_controlled(
                            OrderedTupleRef::Single(left.as_deref().map(OrderedScalarRef::Utf8)),
                            OrderedTupleRef::Single(right.as_deref().map(OrderedScalarRef::Utf8)),
                            &LegacyOrderControl,
                        ),
                        Ok(expected),
                    );
                }
            }
        }
    }
}

#[test]
fn ordered_topn_owned_borrowed_keeps_original_tuple_type_rules() {
    let cases = [
        (
            DataType::Boolean,
            OrderedScalar::Boolean(false),
            OrderedScalar::Boolean(true),
        ),
        (
            DataType::Int8,
            OrderedScalar::Int8(i8::MIN),
            OrderedScalar::Int8(i8::MAX),
        ),
        (
            DataType::Int16,
            OrderedScalar::Int16(i16::MIN),
            OrderedScalar::Int16(i16::MAX),
        ),
        (
            DataType::Int32,
            OrderedScalar::Int32(i32::MIN),
            OrderedScalar::Int32(i32::MAX),
        ),
        (
            DataType::Int64,
            OrderedScalar::Int64(i64::MIN),
            OrderedScalar::Int64(i64::MAX),
        ),
        (
            DataType::FixedSizeBinary(16),
            OrderedScalar::LargeInt(i128::MIN),
            OrderedScalar::LargeInt(i128::MAX),
        ),
        (
            DataType::Date32,
            OrderedScalar::Date32(-1),
            OrderedScalar::Date32(1),
        ),
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            OrderedScalar::Timestamp(-1),
            OrderedScalar::Timestamp(1),
        ),
        (
            DataType::Decimal128(2, 1),
            OrderedScalar::Decimal128(-99),
            OrderedScalar::Decimal128(99),
        ),
    ];
    for (data_type, left, right) in cases {
        let contract = RuntimeOrderContract::new([RuntimeOrderKey::new(data_type)], [9; 32]);
        assert_eq!(
            contract.compare_borrowed_controlled(
                OrderedTupleRef::Single(Some(left.as_borrowed())),
                OrderedTupleRef::Single(Some(right.as_borrowed())),
                &LegacyOrderControl,
            ),
            Ok(Ordering::Less),
        );
        assert_eq!(
            contract.compare(
                &OrderedTuple::new([Some(left)]),
                &OrderedTuple::new([Some(right)])
            ),
            Ok(Ordering::Less)
        );
    }
    for (data_type, value) in [
        (DataType::FixedSizeBinary(8), OrderedScalarRef::LargeInt(0)),
        (
            DataType::Decimal128(2, 1),
            OrderedScalarRef::Decimal128(100),
        ),
        (
            DataType::Decimal128(2, 1),
            OrderedScalarRef::Decimal128(-100),
        ),
        (DataType::Utf8, OrderedScalarRef::Int64(0)),
    ] {
        let contract = RuntimeOrderContract::new([RuntimeOrderKey::new(data_type)], [9; 32]);
        assert_eq!(
            contract.compare_borrowed_controlled(
                OrderedTupleRef::Single(Some(value)),
                OrderedTupleRef::Single(None),
                &LegacyOrderControl
            ),
            Err(ControlledOrderedTupleError::Tuple(
                OrderedTupleError::TypeMismatch
            ))
        );
    }
    let contract = RuntimeOrderContract::new([RuntimeOrderKey::new(DataType::Utf8)], [9; 32]);
    let empty = OrderedTuple::new([]);
    assert_eq!(
        contract.compare(&empty, &empty),
        Err(OrderedTupleError::ArityMismatch)
    );
}

/// Interruption is driven through the real public control port, with no
/// wall-clock timeout or allocator hook. An equal long prefix must stop.
#[test]
fn ordered_topn_owned_borrowed_utf8_checks_control_inside_long_prefix() {
    use novarocks_functions::{KernelEvaluationControl, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK};
    use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};
    struct Control {
        units: AtomicU32,
        cause: KernelFailure,
    }
    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
            let observed = self.units.fetch_add(units, AtomicOrdering::Relaxed) + units;
            if observed >= 2 * MAX_UNOBSERVED_KERNEL_WORK {
                Err(self.cause.clone())
            } else {
                Ok(())
            }
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            panic!("ordered comparison never waits")
        }
    }
    let text = "x".repeat(1 << 20);
    let contract = RuntimeOrderContract::new([RuntimeOrderKey::new(DataType::Utf8)], [1; 32]);
    for cause in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
    ] {
        let control = Control {
            units: AtomicU32::new(0),
            cause: cause.clone(),
        };
        assert_eq!(
            contract.compare_borrowed_controlled(
                OrderedTupleRef::Single(Some(OrderedScalarRef::Utf8(&text))),
                OrderedTupleRef::Single(Some(OrderedScalarRef::Utf8(&text))),
                &control
            ),
            Err(ControlledOrderedTupleError::Kernel(cause))
        );
        let observed = control.units.load(AtomicOrdering::Relaxed);
        assert!(observed >= 2 * MAX_UNOBSERVED_KERNEL_WORK);
        assert!(observed < 4 * MAX_UNOBSERVED_KERNEL_WORK);
    }
}

#[test]
fn arrow_membership_encoder_uses_the_frozen_contract_and_nrfc_frame() {
    let schema = membership_schema_for_test(&DataType::Int32);
    let digest: [u8; 32] = Sha256::digest(&schema).into();
    let producer = RuntimeFilterProducerContract::membership(
        RuntimeFilterBindingId::new(7),
        RuntimeFilterChannelId::new(9),
        RuntimeFilterExecutionContract::Membership(
            RuntimeFilterMembershipSchema::from_canonical(schema, digest).unwrap(),
        ),
    )
    .unwrap();
    let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(2), None, Some(1), Some(2)]));

    let MembershipContributionEncodingOutcome::Contributions(contributions) =
        encode_membership_contributions(&producer, &input, usize::MAX).unwrap()
    else {
        panic!("the complete canonical contribution fits");
    };
    assert_eq!(contributions.len(), 1);
    assert_eq!(contributions[0].contract_digest(), digest);
    let decoded = decode_contribution(
        contributions[0].canonical_bytes(),
        &digest,
        ContributionCodecExpectation::membership(&DataType::Int32, digest),
        usize::MAX,
    )
    .unwrap();
    assert_eq!(
        decoded,
        RuntimeFilterContribution::membership(ValueDomainDelta::new(
            MembershipValues::int32([1, 2]),
            true
        ))
    );
}

#[test]
fn arrow_membership_encoder_fails_open_without_emitting_a_partial_domain() {
    let schema = membership_schema_for_test(&DataType::Int64);
    let digest: [u8; 32] = Sha256::digest(&schema).into();
    let producer = RuntimeFilterProducerContract::membership(
        RuntimeFilterBindingId::new(7),
        RuntimeFilterChannelId::new(9),
        RuntimeFilterExecutionContract::Membership(
            RuntimeFilterMembershipSchema::from_canonical(schema, digest).unwrap(),
        ),
    )
    .unwrap();
    let input: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![1_i64, 2, 3]));

    assert_eq!(
        encode_membership_contributions(&producer, &input, 1).unwrap(),
        MembershipContributionEncodingOutcome::Unavailable(
            MembershipContributionEncodingUnavailable::ResourceOrSize
        ),
    );
}

#[test]
fn final_domain_array_encoder_uses_the_exact_canonical_domain_budget() {
    let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(2), None, Some(1), Some(2)]));

    let FinalDomainArrayEncodingOutcome::FinalDomain(final_domain) =
        encode_final_domain_from_array(&DataType::Int32, [4; 32], &input, usize::MAX).unwrap()
    else {
        panic!("the full final-domain payload fits");
    };
    let expected = encode_value_domain(
        &ValueDomainDelta::new(MembershipValues::int32([1, 2]), true),
        usize::MAX,
    )
    .unwrap();
    assert_eq!(final_domain.canonical_bytes().as_ref(), expected.as_slice());
    assert_eq!(final_domain.contract_digest(), [4; 32]);

    assert_eq!(
        encode_final_domain_from_array(&DataType::Int32, [4; 32], &input, 1).unwrap(),
        FinalDomainArrayEncodingOutcome::Unavailable(
            MembershipContributionEncodingUnavailable::ResourceOrSize
        ),
    );
}

#[test]
fn membership_frame_uses_the_v1_nrfc_fixture_bytes() {
    let contribution = RuntimeFilterContribution::membership(ValueDomainDelta::new(
        MembershipValues::int32([2, 1, 2]),
        true,
    ));
    let digest = [0xA5; 32];

    let encoded = encode_contribution(
        &contribution,
        ContributionCodecExpectation::membership(&DataType::Int32, digest),
        usize::MAX,
    )
    .expect("the canonical membership contribution encodes");

    let expected = [
        b'N', b'R', b'F', b'C', 0, 1, 1, 0, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5,
        0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5,
        0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0xA5, 0, 0, 0, 0, 0, 0, 0, 72, 0, 0, 0, 0, 0, 0,
        0, 46, b'n', b'o', b'v', b'a', b'r', b'o', b'c', b'k', b's', b'.', b'r', b'u', b'n', b't',
        b'i', b'm', b'e', b'-', b'f', b'i', b'l', b't', b'e', b'r', b'.', b'v', b'a', b'l', b'u',
        b'e', b'-', b'd', b'o', b'm', b'a', b'i', b'n', b'-', b'd', b'e', b'l', b't', b'a', b'.',
        b'v', b'1', 4, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 2, 1,
    ];
    assert_eq!(encoded.payload(), expected);
}

#[test]
fn contribution_round_trips_each_canonical_payload_kind() {
    let membership_type = DataType::Int64;
    let membership = RuntimeFilterContribution::membership(ValueDomainDelta::new(
        MembershipValues::int64([9, 3]),
        false,
    ));
    let membership_expectation =
        ContributionCodecExpectation::membership(&membership_type, [1; 32]);
    assert_round_trip(membership, membership_expectation, [1; 32]);

    let order = RuntimeOrderContract::new([RuntimeOrderKey::new(DataType::Int32)], [2; 32]);
    let ordered = RuntimeFilterContribution::ordered_bound(OrderedBoundUpdate::new(
        [2; 32],
        OrderedTuple::new([Some(OrderedScalar::Int32(7))]),
    ));
    assert_round_trip(
        ordered,
        ContributionCodecExpectation::OrderedBound(&order),
        [2; 32],
    );

    let topk_contract = RuntimeTopKSummaryContract::new(order.clone(), 2, [3; 32]);
    let topk = RuntimeFilterContribution::top_k_summary(TopKSummary::new(
        [3; 32],
        [OrderedTuple::new([Some(OrderedScalar::Int32(7))])],
    ));
    assert_round_trip(
        topk,
        ContributionCodecExpectation::TopKSummary(&topk_contract),
        [3; 32],
    );

    let final_domain = RuntimeFilterContribution::final_domain(FinalDomainShard::new(
        [4; 32],
        ValueDomainDelta::new(MembershipValues::int64([5]), true),
    ));
    assert_round_trip(
        final_domain,
        ContributionCodecExpectation::final_domain(&membership_type, [4; 32]),
        [4; 32],
    );
}

#[test]
fn decoder_rejects_a_trailing_or_noncanonical_membership_frame() {
    let data_type = DataType::Int32;
    let contribution = RuntimeFilterContribution::membership(ValueDomainDelta::new(
        MembershipValues::int32([1, 2]),
        false,
    ));
    let expectation = ContributionCodecExpectation::membership(&data_type, [7; 32]);
    let encoded = encode_contribution(&contribution, expectation, usize::MAX).unwrap();

    let mut trailing = encoded.payload().to_vec();
    trailing.push(0);
    assert_eq!(
        decode_contribution(&trailing, &[7; 32], expectation, usize::MAX),
        Err(ContributionCodecError::TrailingBytes),
    );

    let mut duplicate = encoded.payload().to_vec();
    let body_len_offset = 40;
    let body_len = u64::from_be_bytes(duplicate[body_len_offset..48].try_into().unwrap());
    let first_value_offset = 48 + 8 + FINGERPRINT_VERSION_TAG.len() + 1 + 8;
    duplicate.splice(first_value_offset + 4..first_value_offset + 4, [0, 0, 0, 2]);
    duplicate[body_len_offset..48].copy_from_slice(&(body_len + 4).to_be_bytes());
    assert_eq!(
        decode_contribution(&duplicate, &[7; 32], expectation, usize::MAX),
        Err(ContributionCodecError::NonCanonicalPayload),
    );
}

#[test]
fn ordered_topk_and_final_domain_use_the_v1_body_fixtures() {
    let order = RuntimeOrderContract::new(
        [RuntimeOrderKey::with_order(
            DataType::Int32,
            RuntimeOrderSortDirection::Descending,
            RuntimeOrderNullOrder::First,
        )],
        [2; 32],
    );
    let tuple = OrderedTuple::new([Some(OrderedScalar::Int32(7))]);
    let ordered = encode_contribution(
        &RuntimeFilterContribution::ordered_bound(
            OrderedBoundUpdate::try_new(&order, tuple.clone()).unwrap(),
        ),
        ContributionCodecExpectation::OrderedBound(&order),
        usize::MAX,
    )
    .unwrap();
    assert_eq!(
        &ordered.payload()[..8],
        &[b'N', b'R', b'F', b'C', 0, 1, 2, 0]
    );
    assert_eq!(
        &ordered.payload()[48..],
        &[0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 0, 7]
    );

    let topk_contract = RuntimeTopKSummaryContract::new(order.clone(), 2, [3; 32]);
    let topk = encode_contribution(
        &RuntimeFilterContribution::top_k_summary(
            TopKSummary::try_new(&topk_contract, [tuple]).unwrap(),
        ),
        ContributionCodecExpectation::TopKSummary(&topk_contract),
        usize::MAX,
    )
    .unwrap();
    assert_eq!(&topk.payload()[..8], &[b'N', b'R', b'F', b'C', 0, 1, 3, 0]);
    assert_eq!(
        &topk.payload()[48..],
        &[
            0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 0, 7
        ]
    );

    let membership_type = DataType::Int64;
    let final_domain = encode_contribution(
        &RuntimeFilterContribution::final_domain(FinalDomainShard::new(
            [9; 32],
            ValueDomainDelta::new(MembershipValues::int64([11, 13]), false),
        )),
        ContributionCodecExpectation::final_domain(&membership_type, [4; 32]),
        usize::MAX,
    )
    .unwrap();
    assert_eq!(
        &final_domain.payload()[..8],
        &[b'N', b'R', b'F', b'C', 0, 1, 4, 0]
    );
    assert_eq!(&final_domain.payload()[48..80], &[9; 32]);
    assert_eq!(
        &final_domain.payload()[80..],
        &[
            0, 0, 0, 0, 0, 0, 0, 46, b'n', b'o', b'v', b'a', b'r', b'o', b'c', b'k', b's', b'.',
            b'r', b'u', b'n', b't', b'i', b'm', b'e', b'-', b'f', b'i', b'l', b't', b'e', b'r',
            b'.', b'v', b'a', b'l', b'u', b'e', b'-', b'd', b'o', b'm', b'a', b'i', b'n', b'-',
            b'd', b'e', b'l', b't', b'a', b'.', b'v', b'1', 5, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0,
            0, 0, 0, 11, 0, 0, 0, 0, 0, 0, 0, 13, 0,
        ][..]
    );
}

fn assert_round_trip(
    contribution: RuntimeFilterContribution,
    expectation: ContributionCodecExpectation<'_>,
    digest: [u8; 32],
) {
    let encoded = encode_contribution(&contribution, expectation, usize::MAX).unwrap();
    assert_eq!(
        decode_contribution(encoded.payload(), &digest, expectation, usize::MAX).unwrap(),
        contribution
    );
}

fn membership_schema_for_test(data_type: &DataType) -> Vec<u8> {
    let mut schema = b"novarocks.runtime-filter.artifact-schema".to_vec();
    schema.push(1);
    schema.push(match data_type {
        DataType::Boolean => 1,
        DataType::Int8 => 2,
        DataType::Int16 => 3,
        DataType::Int32 => 4,
        DataType::Int64 => 5,
        DataType::FixedSizeBinary(width) if *width == LARGEINT_BYTE_WIDTH => 6,
        DataType::Float32 => 7,
        DataType::Float64 => 8,
        DataType::Utf8 => 9,
        DataType::Date32 => 10,
        _ => panic!("test schema only needs primitive membership types"),
    });
    schema.push(2);
    schema
}

// Independent v1 bytes: count2; Int64/ASC/NULLS_LAST; timestamp-us UTC/DESC/NULLS_FIRST.
fn original_streaming_order_fixture() -> (Vec<RuntimeOrderKey>, [u8; 32], [u8; 32]) {
    let keys = vec![
        RuntimeOrderKey::with_value_type(
            novarocks_functions::FunctionValueType::new(DataType::Int64, false),
            RuntimeOrderSortDirection::Ascending,
            RuntimeOrderNullOrder::Last,
        ),
        RuntimeOrderKey::with_value_type(
            novarocks_functions::FunctionValueType::new(
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            RuntimeOrderSortDirection::Descending,
            RuntimeOrderNullOrder::First,
        ),
    ];
    let comparator = [
        0xdf, 0xe9, 0x6e, 0xae, 0xfe, 0x17, 0x10, 0xfe, 0xde, 0x48, 0x96, 0xe5, 0x52, 0xae, 0x59,
        0xd6, 0x4a, 0x34, 0x01, 0x34, 0x24, 0x8a, 0x64, 0x87, 0x46, 0xa1, 0x74, 0xc9, 0x26, 0x6e,
        0x77, 0x34,
    ];
    let order = [
        0x17, 0xb6, 0x73, 0x06, 0x05, 0x19, 0xf1, 0x38, 0xc8, 0x7d, 0xd8, 0xe7, 0x73, 0xff, 0x3a,
        0x3d, 0x66, 0x51, 0x8e, 0xa5, 0xea, 0x0f, 0x2b, 0xbb, 0x1c, 0x8c, 0x33, 0x62, 0x06, 0x2b,
        0x60, 0x6a,
    ];
    (keys, comparator, order)
}

#[test]
fn streaming_fragment_order_preserves_original_bytes_full_keys_and_owned_backing() {
    let (keys, comparator, order) = original_streaming_order_fixture();
    let pure = RuntimeOrderContract::from_fragment_contract(keys.clone(), comparator, order)
        .expect("original strict entry and byte format");
    let original_backing = keys.as_ptr();
    let mut work = Vec::new();
    RuntimeOrderContract::validate_fragment_keys_observed(&keys, comparator, order, |units| {
        work.push(units);
        Ok::<_, ()>(())
    })
    .expect("observed canonical validation");
    let observed = RuntimeOrderContract::from_frozen_keys(keys, comparator, order);
    assert_eq!(observed, pure);
    assert_eq!(observed.keys().as_ptr(), original_backing);
    assert_eq!(observed.keys().len(), 2);
    assert!(!observed.keys()[0].value_type().unwrap().nullable());
    assert!(observed.keys()[1].value_type().unwrap().nullable());
    assert_eq!(
        observed.keys()[1].direction(),
        RuntimeOrderSortDirection::Descending
    );
    assert_eq!(
        observed.keys()[1].null_order(),
        RuntimeOrderNullOrder::First
    );
    assert_eq!(work.iter().filter(|units| **units == 0).count(), 2);
}

#[test]
fn streaming_fragment_order_keeps_comparator_order_and_unsupported_first_causes() {
    let (keys, comparator, order) = original_streaming_order_fixture();
    let mut wrong_comparator = comparator;
    wrong_comparator[0] ^= 1;
    let mut wrong_order = order;
    wrong_order[0] ^= 1;
    let first = RuntimeOrderContract::validate_fragment_keys_observed(
        &keys,
        wrong_comparator,
        wrong_order,
        |_| Ok::<_, ()>(()),
    )
    .expect_err("comparator is checked before order");
    let RuntimeOrderContractValidationFailure::Contract(first) = first else {
        panic!("original contract failure");
    };
    assert_eq!(first.detail(), "ordered comparator digest mismatch");
    let second = RuntimeOrderContract::validate_fragment_keys_observed(
        &keys,
        comparator,
        wrong_order,
        |_| Ok::<_, ()>(()),
    )
    .expect_err("wrong order");
    let RuntimeOrderContractValidationFailure::Contract(second) = second else {
        panic!("original contract failure");
    };
    assert_eq!(second.detail(), "ordered contract digest mismatch");
    let empty = RuntimeOrderContract::from_fragment_contract([], comparator, order)
        .expect_err("original empty contract refusal");
    assert_eq!(empty.detail(), "ordered contract has no keys");
    let unsupported = RuntimeOrderContract::from_fragment_contract(
        [RuntimeOrderKey::new(DataType::Float64)],
        comparator,
        order,
    )
    .expect_err("membership vocabulary does not expand ordered support");
    assert_eq!(
        unsupported.detail(),
        "ordered contract has unsupported key type"
    );
}

#[test]
fn streaming_fragment_order_returns_each_original_work_failure_without_tail() {
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct Original;
    let (keys, comparator, order) = original_streaming_order_fixture();
    let mut successful = Vec::new();
    RuntimeOrderContract::validate_fragment_keys_observed(&keys, comparator, order, |units| {
        successful.push(units);
        Ok::<_, Original>(())
    })
    .expect("actual successful observations");
    for refused in 0..successful.len() {
        let mut prefix = Vec::new();
        let result = RuntimeOrderContract::validate_fragment_keys_observed(
            &keys,
            comparator,
            order,
            |units| {
                prefix.push(units);
                if prefix.len() == refused + 1 {
                    Err(Original)
                } else {
                    Ok(())
                }
            },
        );
        assert!(matches!(
            result,
            Err(RuntimeOrderContractValidationFailure::Work(Original))
        ));
        assert_eq!(prefix, successful[..=refused]);
    }
    let boundary = successful.iter().position(|units| *units == 0).unwrap();
    let mut wrong_comparator = comparator;
    wrong_comparator[0] ^= 1;
    let mut prefix = Vec::new();
    let result = RuntimeOrderContract::validate_fragment_keys_observed(
        &keys,
        wrong_comparator,
        order,
        |units| {
            prefix.push(units);
            if units == 0 { Err(Original) } else { Ok(()) }
        },
    );
    assert!(matches!(
        result,
        Err(RuntimeOrderContractValidationFailure::Work(Original))
    ));
    assert_eq!(prefix, successful[..=boundary]);
}

fn membership_producer(schema: RuntimeFilterMembershipSchema) -> RuntimeFilterProducerContract {
    RuntimeFilterProducerContract::membership(
        RuntimeFilterBindingId::new(7),
        RuntimeFilterChannelId::new(9),
        RuntimeFilterExecutionContract::Membership(schema),
    )
    .unwrap()
}

fn membership_schema(data_type: &DataType) -> RuntimeFilterMembershipSchema {
    RuntimeFilterMembershipSchema::new(
        data_type,
        crate::runtime_filter::RuntimeFilterNullSemantics::NullSafeEqual,
    )
    .unwrap()
}

/// Build the v1 bytes directly from the distinct, ordered wire keys. Each
/// fixture also supplies a NULL in row 1 for a separate NULL-only frame.
fn check_membership_frames(
    schema: RuntimeFilterMembershipSchema,
    input: ArrayRef,
    declaration: &[u8],
    keys: &[&[u8]],
) {
    let digest = schema.digest();
    let producer = membership_producer(schema);
    let empty = input.slice(0, 0);
    assert_eq!(
        encode_membership_contributions(&producer, &empty, 0).unwrap(),
        MembershipContributionEncodingOutcome::Contributions(Vec::new())
    );
    let null = input.slice(1, 1);
    for (array, keys) in [(input, keys), (null, &keys[..0])] {
        let mut body = 46u64.to_be_bytes().to_vec();
        body.extend_from_slice(b"novarocks.runtime-filter.value-domain-delta.v1");
        body.extend_from_slice(declaration);
        body.extend_from_slice(&(keys.len() as u64).to_be_bytes());
        for key in keys {
            if declaration == [9] {
                body.extend_from_slice(&(key.len() as u64).to_be_bytes());
            }
            body.extend_from_slice(key);
        }
        body.push(1);
        let mut expected = b"NRFC\x00\x01\x01\x00".to_vec();
        expected.extend_from_slice(&digest);
        expected.extend_from_slice(&(body.len() as u64).to_be_bytes());
        expected.extend_from_slice(&body);
        let MembershipContributionEncodingOutcome::Contributions(frames) =
            encode_membership_contributions(&producer, &array, expected.len()).unwrap()
        else {
            panic!("exact frame budget must admit the complete domain");
        };
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].canonical_bytes().as_slice(), expected.as_slice());
        assert_eq!(
            encode_membership_contributions(&producer, &array, expected.len() - 1).unwrap(),
            MembershipContributionEncodingOutcome::Unavailable(
                MembershipContributionEncodingUnavailable::ResourceOrSize
            )
        );
    }
}

#[test]
fn membership_text_counts_distinct_bytes_across_physical_carriers() {
    use arrow::array::{DictionaryArray, StringArray, StringViewArray};
    use arrow::datatypes::Int32Type;
    let wide = "港".repeat(1024);
    let cells = vec![Some(wide.as_str()), None, Some("a"), Some(wide.as_str())];
    let dictionary = DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(0), None, Some(1), Some(2)]),
        Arc::new(StringArray::from(vec![wide.as_str(), "a", wide.as_str()])),
    );
    for (key_type, array) in [
        (
            DataType::Utf8,
            Arc::new(StringArray::from(cells.clone())) as ArrayRef,
        ),
        (DataType::Utf8View, Arc::new(StringViewArray::from(cells))),
        (DataType::Utf8, Arc::new(dictionary)),
    ] {
        let schema = membership_schema(&key_type);
        assert_eq!(
            encode_membership_contributions(&membership_producer(schema.clone()), &array, 1024)
                .unwrap(),
            MembershipContributionEncodingOutcome::Unavailable(
                MembershipContributionEncodingUnavailable::ResourceOrSize
            )
        );
        check_membership_frames(schema, array, &[9], &[b"a", wide.as_bytes()]);
    }
}

#[test]
fn membership_fixed_counts_unique_canonical_values() {
    use arrow::array::Float64Array;
    check_membership_frames(
        membership_schema(&DataType::Int32),
        Arc::new(Int32Array::from(vec![Some(1), None, Some(-1), Some(1)])),
        &[4],
        &[&(-1_i32).to_be_bytes(), &1_i32.to_be_bytes()],
    );
    check_membership_frames(
        membership_schema(&DataType::Float64),
        Arc::new(Float64Array::from(vec![
            Some(-0.0),
            None,
            Some(f64::NAN),
            Some(0.0),
            Some(f64::from_bits(0xfff8_0020_0000_0000)),
        ])),
        &[8],
        &[&0u64.to_be_bytes(), &0x7ff8_0000_0000_0000u64.to_be_bytes()],
    );
}

#[test]
fn membership_temporal_counts_relation_keys_and_checks_rows_after_size_refusal() {
    use arrow::array::FixedSizeBinaryArray;
    use novarocks_scalar_types::{
        FunctionValueType, TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    let ty = TemporalType::TimeWithTimeZone(TemporalPrecision::PICOSECONDS);
    let storage = ValueTypeStorageLifetime::pure();
    let values = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Temporal(ty), true, storage.clone()).unwrap(),
        ValueLayout::try_new(&ty.carrier(), storage).unwrap(),
    )
    .unwrap();
    let schema = RuntimeFilterMembershipSchema::from_canonical_value_type(
        membership_schema(&ty.carrier()).canonical_schema().clone(),
        values,
    )
    .unwrap();
    let array = |last: [u8; 10]| -> ArrayRef {
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some([0_u8; 10]), None, Some(last)].into_iter(),
                10,
            )
            .unwrap(),
        )
    };
    // Local 01:00 +01:00 and midnight UTC have one 12-byte order key.
    let mut local = [0; 10];
    local[..8].copy_from_slice(&3_600_000_000_000_000_i64.to_le_bytes());
    local[8..].copy_from_slice(&60_i16.to_le_bytes());
    check_membership_frames(
        schema.clone(),
        array(local),
        &[13, 10],
        &[&[0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]],
    );
    let error = encode_membership_contributions(&membership_producer(schema), &array([255; 10]), 0)
        .unwrap_err();
    assert_eq!(
        error,
        invalid_array(&ty.carrier(), "invalid temporal filter key")
    );
}

#[test]
fn membership_decimal_overflow_after_an_oversized_prefix_remains_an_error() {
    use arrow::array::Decimal128Array;
    let input: ArrayRef = Arc::new(
        Decimal128Array::from(vec![1i128, 2, i128::MIN])
            .with_precision_and_scale(2, 0)
            .unwrap(),
    );
    let producer = membership_producer(membership_schema(input.data_type()));
    assert_eq!(
        encode_membership_contributions(&producer, &input, 0).unwrap_err(),
        MembershipContributionEncodingError::InvalidDecimal {
            precision: 2,
            scale: 0,
            source: ContributionCodecError::NonCanonicalPayload,
        }
    );
}

/// Observe the private borrow-to-owned boundary. Only the admitted unique
/// prefix can be cloned. All later rows must still reach the reader.
#[test]
fn membership_oversized_key_stops_copying_before_insertion() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static COPIES: AtomicUsize = AtomicUsize::new(0);
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct Key(String);
    impl Clone for Key {
        fn clone(&self) -> Self {
            COPIES.fetch_add(1, Ordering::Relaxed);
            Self(self.0.clone())
        }
    }
    let wide = Key("x".repeat(1 << 16));
    let small = Key("a".into());
    let trailing = Key("b".into());
    for (keys, expected) in [
        (vec![&wide, &small], 0),
        (vec![&small, &small, &wide, &trailing], 1),
    ] {
        let mut reads = 0;
        let outcome = collect_members::<Key, _>(
            keys.len(),
            Some(1024),
            |row| {
                reads += 1;
                Ok(Some(keys[row]))
            },
            |key| key.0.len(),
            |set| MembershipValues::utf8(set.into_iter().map(|key| key.0)),
        )
        .unwrap();
        assert_eq!(reads, keys.len());
        assert_eq!(COPIES.swap(0, Ordering::Relaxed), expected);
        assert_eq!(
            outcome,
            ValueDomainArrayEncodingOutcome::Unavailable(
                MembershipContributionEncodingUnavailable::ResourceOrSize
            )
        );
    }
}
