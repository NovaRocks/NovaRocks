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

use arrow_schema::{DataType, TimeUnit};
use novarocks_local_program::*;
use novarocks_scalar_types::LARGEINT_BYTE_WIDTH;
use sha2::{Digest, Sha256};
use std::sync::Arc;

mod order_keys;
mod sites;

#[test]
fn single_key_ordered_digests_match_frozen_utf8_literals() {
    // Frozen v1 bytes, also independently checked by the runtime's strict
    // contract validator. The compiler uses this original type visitor.
    let cases = [
        (
            FilterSortDirection::Ascending,
            FilterNullOrder::First,
            "77782fddf467caee0ce29343ed593a1acb8cf89a46ef1f6765730c4bdbabc51d",
            "5137b9bc01ebb44e0f02e78917ef2e76a655d5320b360f7ec68ff2566970ca62",
        ),
        (
            FilterSortDirection::Ascending,
            FilterNullOrder::Last,
            "c712d2a8677a0968f10c6e39490fcd77ab08fcd3ee9de29bb1df944a16223bae",
            "a26b9e26239e0842aa3fd6016bcaf0d41d0f69d17b6a078ea57633f17e1eba26",
        ),
        (
            FilterSortDirection::Descending,
            FilterNullOrder::First,
            "e75b9b677a5a21c827d830a9a56dc38d389f51314de51dc18cb6ce7dd186911f",
            "63fd0c611009b809d3e952d66ce73e4a9b966b7f68b395eae784f35ca8331627",
        ),
        (
            FilterSortDirection::Descending,
            FilterNullOrder::Last,
            "ea4e538a3a740e5c6813c79021f0b816aacd03a060a9741902504e4034bdcaae",
            "2efde53cbc305da924d5b722ff253591fa2d9dfe6c137f319531b0108af51d6f",
        ),
    ];
    fn digest(hex: &str) -> [u8; 32] {
        std::array::from_fn(|index| u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).unwrap())
    }
    for (direction, null_order, comparator, order) in cases {
        let actual = single_key_ordered_filter_digests_observed(
            direction,
            null_order,
            |emit| visit_filter_key_type(&DataType::Utf8, emit),
            || Ok::<_, FilterMembershipSchemaError>(()),
        )
        .unwrap();
        assert_eq!(actual, (digest(comparator), digest(order)));
    }
}

#[test]
fn membership_key_predicate_uses_the_canonical_schema_domain() {
    for data_type in [
        DataType::Boolean,
        DataType::Int64,
        DataType::Float64,
        DataType::Utf8,
        DataType::FixedSizeBinary(16),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        DataType::Decimal128(38, 3),
        DataType::Binary,
        DataType::Decimal256(40, 0),
        DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            DataType::Int32,
            true,
        ))),
    ] {
        assert_eq!(
            is_filter_key_type(&data_type),
            encode_filter_key_type(&data_type, &mut Vec::new()).is_ok(),
            "{data_type:?}",
        );
    }
}

#[test]
fn ordered_filter_flat_payload_keeps_the_declared_scalar_domain() {
    use novarocks_scalar_types::{FunctionValueType as V, ValueLogicalType};
    let accepted = [
        DataType::Boolean,
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Utf8,
        DataType::Utf8View,
        DataType::Binary,
        DataType::FixedSizeBinary(7),
        DataType::Date32,
        DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Shanghai".into())),
        DataType::Decimal128(20, 3),
    ];
    for nullable in [false, true] {
        for data_type in &accepted {
            let ty = V::new(data_type.clone(), nullable);
            assert!(is_ordered_filter_flat_payload_type(&ty), "{ty:?}");
            assert_eq!(ty.data_type(), data_type);
            assert_eq!(ty.nullable(), nullable);
        }
        for data_type in [
            DataType::Null,
            DataType::UInt32,
            DataType::LargeUtf8,
            DataType::LargeBinary,
            DataType::List(Arc::new(arrow_schema::Field::new(
                "item",
                DataType::Utf8,
                true,
            ))),
        ] {
            let ty = V::new(data_type, nullable);
            assert!(!is_ordered_filter_flat_payload_type(&ty), "{ty:?}");
        }
        for (data_type, logical) in [
            (DataType::LargeBinary, ValueLogicalType::Json),
            (DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
        ] {
            let ty = V::try_with_logical_type(data_type, nullable, logical).unwrap();
            assert!(!is_ordered_filter_flat_payload_type(&ty), "{ty:?}");
        }
        let largeint = V::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            nullable,
            ValueLogicalType::LargeInt,
        )
        .unwrap();
        assert!(is_ordered_filter_flat_payload_type(&largeint));
    }
}

#[test]
fn complete_domain_and_original_canonical_are_paired_without_semantic_inference() {
    use novarocks_scalar_types::{FunctionValueType as V, ValueLogicalType};
    let canonical = FilterMembershipSchema::try_new(
        &DataType::FixedSizeBinary(16),
        FilterNullSemantics::NeverMatches,
    )
    .unwrap();
    let bytes = StaticFilterContract::membership_from_canonical(
        canonical.clone(),
        V::new(DataType::FixedSizeBinary(16), false),
    )
    .unwrap();
    let uuid = StaticFilterContract::membership_from_canonical(
        canonical.clone(),
        V::try_with_logical_type(DataType::FixedSizeBinary(16), false, ValueLogicalType::Uuid)
            .unwrap(),
    )
    .unwrap();
    assert_ne!(
        bytes, uuid,
        "equal artifact bytes do not author complete execution domains"
    );
    assert!(matches!(
        StaticFilterContract::membership_from_canonical(canonical, V::new(DataType::Int64, false)),
        Err(StaticFilterError::KindContractMismatch)
    ));
}

#[test]
fn rejects_role_mismatch_before_binding_a_session() {
    let ordered = StaticFilterContract::Ordered {
        keys: FilterOrderKeys::from_legacy(std::sync::Arc::from([FilterOrderKey {
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            direction: FilterSortDirection::Ascending,
            null_order: FilterNullOrder::Last,
        }])),
        comparator_digest: [1; 32],
        contract_digest: [2; 32],
    };
    let producer = StaticFilterProducer::try_new(1, 2, ordered).unwrap();
    assert_eq!(producer.kind(), FilterProducerKind::OrderedBound);
    // Build presence is a membership signal; an ordered producer cannot carry it.
    assert!(matches!(
        producer.with_exact_true_build_input(),
        Err(StaticFilterError::KindContractMismatch)
    ));
}

#[test]
fn membership_schema_pins_the_v1_canonical_bytes_and_digest() {
    let schema =
        FilterMembershipSchema::try_new(&DataType::Int32, FilterNullSemantics::NullSafeEqual)
            .expect("int32 null-safe schema is supported");
    assert_eq!(
        schema.canonical_bytes(),
        b"novarocks.runtime-filter.artifact-schema\x01\x04\x02"
    );
    assert_eq!(
        schema.digest(),
        [
            0x92, 0x5d, 0xde, 0xf2, 0x0b, 0x5b, 0xfa, 0x0e, 0xd3, 0xd6, 0xe3, 0x55, 0xf1, 0x18,
            0x79, 0xba, 0xeb, 0x2a, 0x0c, 0x7d, 0x31, 0x0b, 0x56, 0xe2, 0xcc, 0x03, 0x55, 0x57,
            0x10, 0xbf, 0x96, 0x41,
        ]
    );
    assert_eq!(
        FilterMembershipSchema::from_canonical(schema.canonical_bytes(), schema.digest()),
        Ok(schema.clone())
    );
    assert_eq!(
        StaticFilterContract::membership(
            &novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
            FilterNullSemantics::NullSafeEqual
        ),
        Ok(StaticFilterContract::Membership {
            canonical: schema.clone(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
        })
    );
}

#[test]
fn membership_schema_round_trips_parameterized_types_and_refuses_the_rest() {
    for data_type in [
        DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Shanghai".into())),
        DataType::Timestamp(TimeUnit::Second, None),
        DataType::Decimal128(38, 10),
        DataType::FixedSizeBinary(LARGEINT_BYTE_WIDTH),
    ] {
        let schema = FilterMembershipSchema::try_new(&data_type, FilterNullSemantics::NeverMatches)
            .expect("supported membership type");
        let decoded =
            FilterMembershipSchema::from_canonical(schema.canonical_bytes(), schema.digest())
                .expect("exact canonical bytes decode");
        assert_eq!(decoded, schema);
    }
    assert_eq!(
        FilterMembershipSchema::try_new(&DataType::LargeUtf8, FilterNullSemantics::NeverMatches),
        Err(FilterMembershipSchemaError::UnsupportedType)
    );
    let schema =
        FilterMembershipSchema::try_new(&DataType::Int64, FilterNullSemantics::NeverMatches)
            .unwrap();
    assert_eq!(
        FilterMembershipSchema::from_canonical(schema.canonical_bytes(), [0; 32]),
        Err(FilterMembershipSchemaError::DigestMismatch)
    );
    let mut trailing = schema.canonical_bytes().to_vec();
    trailing.push(0);
    let digest: [u8; 32] = Sha256::digest(&trailing).into();
    assert_eq!(
        FilterMembershipSchema::from_canonical(&trailing, digest),
        Err(FilterMembershipSchemaError::TrailingBytes)
    );
}

use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;

#[derive(Debug, PartialEq)]
enum Refusal {
    Observer(usize),
    Schema(FilterMembershipSchemaError),
    Resource(LayoutResourceError),
}
impl From<FilterMembershipSchemaError> for Refusal {
    fn from(error: FilterMembershipSchemaError) -> Self {
        Self::Schema(error)
    }
}
impl From<LayoutResourceError> for Refusal {
    fn from(error: LayoutResourceError) -> Self {
        Self::Resource(error)
    }
}
#[test]
fn canonical_observed_constructor_keeps_artifact_bytes_and_real_requests() {
    let timezone: Arc<str> = "Z".repeat(600).into();
    let ty = DataType::Timestamp(TimeUnit::Microsecond, Some(timezone));
    let pure = FilterMembershipSchema::try_new(&ty, FilterNullSemantics::NullSafeEqual).unwrap();
    let mut requests = Vec::new();
    let mut work_units = 0;
    let observed = FilterMembershipSchema::try_new_observed::<Refusal>(
        &ty,
        FilterNullSemantics::NullSafeEqual,
        |layout| {
            requests.push(layout);
            Ok(())
        },
        |units| {
            work_units += units;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(observed, pure);
    assert_eq!(requests.len(), 2);
    let bytes = std::alloc::Layout::array::<u8>(pure.canonical_bytes().len()).unwrap();
    assert_eq!(requests[0], bytes);
    assert_eq!(
        requests[1],
        novarocks_scalar_types::owned_resources::layout::arc_layout(bytes).unwrap()
    );
    assert!(work_units >= 3 * 600);
}
#[test]
fn canonical_constructor_returns_first_request_or_work_refusal_without_later_callbacks() {
    for refuse_at in 1..=2 {
        let mut calls = 0;
        let result = FilterMembershipSchema::try_new_observed::<Refusal>(
            &DataType::Int64,
            FilterNullSemantics::NeverMatches,
            |_| {
                calls += 1;
                if calls == refuse_at {
                    Err(Refusal::Observer(refuse_at))
                } else {
                    Ok(())
                }
            },
            |_| Ok(()),
        );
        assert_eq!(result.unwrap_err(), Refusal::Observer(refuse_at));
        assert_eq!(calls, refuse_at);
    }
    let mut calls = 0;
    let result = FilterMembershipSchema::try_new_observed::<Refusal>(
        &DataType::Utf8,
        FilterNullSemantics::NeverMatches,
        |_| {
            calls += 1;
            Ok(())
        },
        |_| Err(Refusal::Observer(7)),
    );
    assert_eq!(result.unwrap_err(), Refusal::Observer(7));
    assert_eq!(calls, 0);
}

use novarocks_failure_types::{FailureClass, FailureProjection, RepresentationBoundary};
use std::error::Error;
#[test]
fn canonical_schema_authors_distinguish_construction_format_and_actual_invalid_bytes() {
    let unsupported = FilterMembershipSchema::try_new(
        &DataType::Decimal256(10, 2),
        FilterNullSemantics::NeverMatches,
    )
    .unwrap_err();
    assert_eq!(unsupported, FilterMembershipSchemaError::UnsupportedType);
    assert_eq!(unsupported.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(unsupported.failure_fact().reason().code(), 100);
    let original = FilterMembershipSchema::try_new(
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        FilterNullSemantics::NeverMatches,
    )
    .unwrap();
    let mut bytes = original.canonical_bytes().to_vec();
    let position = bytes.windows(3).position(|x| x == b"UTC").unwrap();
    bytes[position] = 255;
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    let failure = FilterMembershipSchema::from_canonical(&bytes, digest).unwrap_err();
    assert_eq!(failure.failure_fact().class(), FailureClass::Data);
    assert_eq!(failure.failure_fact().reason().code(), 109);
    let cause = failure
        .source()
        .unwrap()
        .downcast_ref::<std::str::Utf8Error>()
        .unwrap();
    assert_eq!(cause.valid_up_to(), 0);
    assert_eq!(cause.error_len(), Some(1));
    assert!(failure.failure_fact().resource().is_none());
    assert!(failure.failure_fact().representation().is_none());
    #[cfg(target_pointer_width = "64")]
    {
        let required = u32::MAX as usize + 1;
        let source = u32::try_from(required).unwrap_err();
        let failure = FilterMembershipSchemaError::TimezoneLengthOverflow { required, source };
        assert_eq!(failure.failure_fact().class(), FailureClass::Representation);
        assert!(failure.failure_fact().resource().is_none());
        let representation = failure.failure_fact().representation().unwrap();
        assert_eq!(
            representation.boundary,
            RepresentationBoundary::SingleOutput
        );
        assert_eq!(representation.required, Some(required as u64));
        assert_eq!(representation.extent_limit, Some(u32::MAX as u64));
        assert_eq!(representation.representable_prefix, None);
        assert!(failure.source().unwrap().is::<std::num::TryFromIntError>());
    }
}

// Owner-local installed-domain qualification, distinct from physical payload
// copying. Literal semantic identities catch width-based nominal inference.

use novarocks_scalar_types::{FunctionValueType as V, ValueLogicalType as L};
#[test]
fn ordered_utf8_view_keeps_the_original_text_tag() {
    let ty = V::new(DataType::Utf8View, false);
    let mut encoded = Vec::new();
    visit_ordered_filter_key_type::<FilterMembershipSchemaError>(ty.data_type(), None, |bytes| {
        encoded.extend_from_slice(bytes);
        Ok(())
    })
    .unwrap();
    assert_eq!(encoded, [9]);
    assert_eq!(ty.data_type(), &DataType::Utf8View);
}

#[test]
fn typed_channels_aggregate_topn_key_preserves_nominal_and_timestamp_domains() {
    for nullable in [false, true] {
        for ty in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Utf8,
            DataType::Utf8View,
            DataType::Date32,
            DataType::Decimal128(18, 3),
            DataType::Timestamp(TimeUnit::Second, None),
            DataType::Timestamp(TimeUnit::Millisecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        ] {
            assert!(is_aggregate_topn_key_type(&V::new(ty, nullable)));
        }
        for ty in [
            DataType::Boolean,
            DataType::Float64,
            DataType::Binary,
            DataType::FixedSizeBinary(16),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ] {
            assert!(!is_aggregate_topn_key_type(&V::new(ty, nullable)));
        }
        assert!(is_aggregate_topn_key_type(
            &V::try_with_logical_type(DataType::FixedSizeBinary(16), nullable, L::LargeInt)
                .unwrap()
        ));
        assert!(!is_aggregate_topn_key_type(
            &V::try_with_logical_type(DataType::FixedSizeBinary(16), nullable, L::Uuid).unwrap()
        ));
        assert!(!is_aggregate_topn_key_type(
            &V::try_with_logical_type(DataType::LargeBinary, nullable, L::Json).unwrap()
        ));
    }
}
