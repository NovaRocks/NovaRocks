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

use novarocks_connector_types::ConnectorScalarValue;
use novarocks_execution::runtime_filter::{
    LogicalVersion, MembershipBatchQuery, MembershipValuesRef, RuntimeFilterArtifactQuery,
    RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
};
use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};
use novarocks_worker_execution::runtime_filter::{
    artifact::{ArtifactKind, ConsumerArtifactProfile},
    artifact_query::WorkerMembershipQuery,
    materializer::{MaterializationAdmission, MaterializationOutcome, materialize_membership},
};
use std::collections::BTreeSet;

fn query(values: MembershipValues) -> WorkerMembershipQuery {
    let schema = RuntimeFilterMembershipSchema::new(
        &values.data_type(),
        RuntimeFilterNullSemantics::NeverMatches,
    )
    .unwrap();
    materialize(&schema, values)
}
fn materialize(
    schema: &RuntimeFilterMembershipSchema,
    values: MembershipValues,
) -> WorkerMembershipQuery {
    let profile = ConsumerArtifactProfile::new(
        BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
        None,
    )
    .unwrap();
    let MaterializationOutcome::Published(bundle) = materialize_membership(
        7,
        &ValueDomainDelta::new(values, false),
        schema,
        LogicalVersion::FIRST,
        &profile,
        MaterializationAdmission::new(1 << 20),
    ) else {
        panic!("expected an exact set")
    };
    WorkerMembershipQuery::membership_typed(&bundle, schema).unwrap()
}
#[test]
fn resident_membership_queries_preserve_canonical_numeric_and_utf8_order() {
    use ConnectorScalarValue::{Int64, Utf8};
    let q = query(MembershipValues::int64([3, 9, 42]));
    let mut hits = [0];
    q.probe(MembershipValuesRef::Int64(&[9, 8]), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [1]);
    assert_eq!(q.non_null_range_may_match(&Int64(8), &Int64(42)), Ok(true));
    let q = query(MembershipValues::utf8(["b", "z"]));
    assert_eq!(
        q.non_null_range_may_match(&Utf8("c".into()), &Utf8("z".into())),
        Ok(true)
    );
}

#[test]
fn integer_membership_distinguishes_holes_from_inclusive_endpoints() {
    use ConnectorScalarValue::Int64;
    let q = query(MembershipValues::int64([1, 7, 42]));
    let mut hits = [0];
    q.probe(MembershipValuesRef::Int64(&[7, 8]), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [1]);
    assert_eq!(q.non_null_range_may_match(&Int64(8), &Int64(41)), Ok(false));
    assert_eq!(q.non_null_range_may_match(&Int64(8), &Int64(42)), Ok(true));

    let q = query(MembershipValues::int64([10, 12]));
    let mut hits = [0];
    q.probe(MembershipValuesRef::Int64(&[10, 11, 12]), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [0b101]);
    assert_eq!(
        q.non_null_range_may_match(&Int64(11), &Int64(11)),
        Ok(false)
    );
    assert_eq!(q.non_null_range_may_match(&Int64(11), &Int64(12)), Ok(true));
}

#[test]
fn membership_utf8_preserves_multibyte_values_across_windows() {
    for prefix in 253..=256 {
        for suffix in ["é", "海", "🦀", "é海🦀tail"] {
            let text = format!("{}{suffix}", "x".repeat(prefix));
            let q = query(MembershipValues::utf8(["", &text]));
            let mut hits = [0];
            q.probe(
                MembershipValuesRef::Utf8(&[Some(""), Some(&text), Some("x")]),
                &mut hits,
                None,
            )
            .unwrap();
            assert_eq!(hits, [3]);
        }
    }
}
#[test]
fn temporal_membership_preserves_instant_equality_and_picosecond_boundaries() {
    use novarocks_scalar_types::{
        FunctionValueType, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
        TimeZoneKey, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };
    let ty = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let storage = ValueTypeStorageLifetime::pure();
    let value_type = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Temporal(ty), false, storage.clone()).unwrap(),
        ValueLayout::try_new(&ty.carrier(), storage).unwrap(),
    )
    .unwrap();
    let schema =
        RuntimeFilterMembershipSchema::new(&ty.carrier(), RuntimeFilterNullSemantics::NeverMatches)
            .unwrap();
    let schema = RuntimeFilterMembershipSchema::from_canonical_value_type(
        schema.canonical_schema().clone(),
        value_type,
    )
    .unwrap();
    let instant = TemporalMicros::new(-1, 999_998).unwrap();
    let encode = |instant, zone| {
        TemporalValue::TimestampWithTimeZone { instant, zone }
            .relation_key(ty)
            .unwrap()
            .order_bytes()
    };
    let utc = encode(instant, TimeZoneKey::UTC);
    let shanghai = TimeZoneKey::parse("Asia/Shanghai").unwrap();

    let q = materialize(
        &schema,
        MembershipValues::Temporal {
            carrier_width: 14,
            values: BTreeSet::from([utc]),
        },
    );
    let keys = [
        Some(encode(instant, shanghai)),
        Some(encode(TemporalMicros::new(-1, 999_999).unwrap(), shanghai)),
    ];
    let mut hits = [0];
    q.probe(MembershipValuesRef::Temporal(&keys), &mut hits, None)
        .unwrap();
    assert_eq!(hits, [1]);
}
