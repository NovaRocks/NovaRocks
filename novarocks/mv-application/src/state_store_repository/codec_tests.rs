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

use std::collections::BTreeSet;

use super::super::catalog::{
    AGGREGATE_LAYOUT_PROJECTION_SCHEMA, FIRST_SLOTLESS_PROJECTION_SCHEMA,
    PUBLIC_VIEW_PROJECTION_SCHEMA, schema_catalog,
};
use super::super::key::{
    MvKeyKind, decode_key, dependency_by_downstream_key, dependency_by_upstream_key,
    projection_by_id_key, sequence_key, target_lookup_key,
};
use super::{
    DecodedMvRecord, MvRecordKind, MvSequence, ProjectionRow, StoredMvProjectionAvro,
    decode_keyed_projection, decode_record, encode_keyed_projection, encode_record,
};
use crate::dependency::{MvDependencyObjectRef, MvDependencyObjectType, MvDependencyStorageEngine};
use crate::persistence::keyed_documents::StoredKeyedMvProjection;
use crate::persistence::test_support::sample_keyed_projection;
use crate::product::MvTarget;
use crate::repository::MvTargetLookup;
use bytes::Bytes;
use novarocks_state_store_api::{Key, Value};
use uuid::Uuid;

fn projection() -> StoredKeyedMvProjection {
    StoredKeyedMvProjection {
        mv_id: 7,
        facts: sample_keyed_projection(
            MvTarget::from_parts(Some("ice"), "sales", "orders_mv"),
            Some(11),
        ),
    }
}

// Obtain the canonical projection DTO, then mutate one field for negative
// tests. This uses no retired model conversion or legacy document encoder.
fn projection_dto(expected: &StoredKeyedMvProjection) -> super::StoredMvProjectionAvro {
    let key = projection_by_id_key(expected.mv_id).unwrap();
    let value = encode_keyed_projection(Uuid::now_v7(), expected).unwrap();
    decode_record::<super::StoredMvProjectionAvro>(&key, &value)
        .unwrap()
        .value
}

fn upstream() -> MvDependencyObjectRef {
    MvDependencyObjectRef {
        catalog: Some("ICE".to_string()),
        database_or_namespace: "Sales".to_string(),
        name: "Orders".to_string(),
        object_type: MvDependencyObjectType::Table,
        storage_engine: MvDependencyStorageEngine::Iceberg,
    }
}

#[test]
fn current_key_classifier_is_closed_and_rejects_legacy_runtime_families() {
    let projection = projection_by_id_key(9).expect("projection key");
    assert_eq!(
        std::str::from_utf8(projection.as_bytes()).unwrap(),
        "novarocks/frontend/mv/accelerator/v3/projection/by-id/0000000000000009"
    );
    assert_eq!(decode_key(&projection).unwrap().kind, MvKeyKind::Projection);
    assert_eq!(
        decode_key(&target_lookup_key("ICE", "Sales", "Orders").unwrap())
            .unwrap()
            .kind,
        MvKeyKind::TargetLookup
    );

    for raw in [
        "novarocks/frontend/mv/v1/definition/by-id/0000000000000001",
        "novarocks/frontend/mv/v1/refresh/by-id/0000000000000001",
        "novarocks/frontend/mv/v1/partition/by-mv/0000000000000001/61",
        "novarocks/frontend/mv/accelerator/v1/projection/by-id/0000000000000001",
        "novarocks/frontend/mv/accelerator/v2/projection/by-id/0000000000000001",
        "novarocks/frontend/mv/accelerator/v2/refresh/by-id/0000000000000001",
        "novarocks/frontend/mv/accelerator/v2/unknown/value",
    ] {
        let key = Key::try_from(Bytes::from(raw)).unwrap();
        assert!(decode_key(&key).is_err(), "{raw} must remain unreachable");
    }
}

#[test]
fn dependency_indexes_share_one_canonical_identity() {
    let downstream = dependency_by_downstream_key(7, &upstream(), 7).unwrap();
    let upstream = dependency_by_upstream_key(&upstream(), 7, 7).unwrap();
    assert_eq!(
        decode_key(&downstream).unwrap().kind,
        MvKeyKind::DependencyDownstream
    );
    assert_eq!(
        decode_key(&upstream).unwrap().kind,
        MvKeyKind::DependencyUpstream
    );
}

#[test]
fn projection_codec_round_trips_complete_source_revision_and_waterline() {
    let expected = projection();
    let key = projection_by_id_key(expected.mv_id).unwrap();
    let operation_id = Uuid::now_v7();
    let value = encode_keyed_projection(operation_id, &expected).unwrap();
    let decoded = decode_keyed_projection(&key, &value).unwrap();
    assert_eq!(decoded.operation_id, operation_id);
    assert_eq!(decoded.value, expected);
    let source = decoded.value.facts.source_revision();
    assert_eq!(source.target.instance_id.as_str(), "ice");
    assert_eq!(source.target.namespace.as_ref(), "sales");
    assert_eq!(source.target.table.as_ref(), "orders_mv");
    assert!(source.publication_revision.is_some());
    assert_eq!(
        source
            .publication_output_version
            .as_ref()
            .and_then(|version| version.snapshot_id()),
        Some(11)
    );
}

#[test]
fn envelope_rejects_wrong_kind_unknown_schema_and_corruption() {
    let operation_id = Uuid::now_v7();
    let value = encode_record(
        MvRecordKind::TargetLookup,
        operation_id,
        &MvTargetLookup { mv_id: 7 },
    )
    .unwrap();
    let wrong_key = projection_by_id_key(7).unwrap();
    assert!(decode_record::<MvTargetLookup>(&wrong_key, &value).is_err());

    let target = target_lookup_key("ice", "sales", "orders").unwrap();
    let mut v1_envelope = value.clone().into_bytes().to_vec();
    v1_envelope[4] = 1;
    let v1_envelope = Value::try_from(Bytes::from(v1_envelope)).unwrap();
    let error = decode_record::<MvTargetLookup>(&target, &v1_envelope)
        .expect_err("v1 envelope must not be readable");
    assert!(error.contains("unsupported MV Accelerator envelope version 1"));

    let mut unknown_schema = value.clone().into_bytes().to_vec();
    unknown_schema[6..10].copy_from_slice(&999_i32.to_be_bytes());
    let unknown_schema = Value::try_from(Bytes::from(unknown_schema)).unwrap();
    assert!(decode_record::<MvTargetLookup>(&target, &unknown_schema).is_err());

    let mut malformed = value.into_bytes().to_vec();
    malformed[0] = b'X';
    let malformed = Value::try_from(Bytes::from(malformed)).unwrap();
    assert!(decode_record::<MvTargetLookup>(&target, &malformed).is_err());
}

#[test]
fn sequence_contains_only_the_internal_mv_id_high_water_mark() {
    let key = sequence_key().unwrap();
    let sequence = MvSequence {
        last_allocated_id: 42,
    };
    let value = encode_record(MvRecordKind::Sequence, Uuid::now_v7(), &sequence).unwrap();
    let decoded: DecodedMvRecord<MvSequence> = decode_record(&key, &value).unwrap();
    assert_eq!(decoded.value, sequence);
}

#[test]
fn schema_catalog_contains_exactly_four_current_accelerator_subjects() {
    let catalog = schema_catalog().expect("MV Accelerator schema catalog");
    catalog.validate_unique_entries().unwrap();
    catalog.validate_compatibility().unwrap();
    assert_eq!(
        catalog.subjects().collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "mv.accelerator_dependency",
            "mv.accelerator_projection",
            "mv.accelerator_sequence",
            "mv.accelerator_target_lookup",
        ])
    );
    for subject in catalog.subjects() {
        assert!(catalog.entry(subject, 1).is_err());
        assert!(catalog.entry(subject, 2).is_err());
        assert_eq!(
            catalog.latest(subject).unwrap().id(),
            if subject == "mv.accelerator_projection" {
                PUBLIC_VIEW_PROJECTION_SCHEMA
            } else {
                3
            }
        );
    }
    assert_eq!(
        catalog.entry("mv.accelerator_projection", 3).unwrap().id(),
        3
    );
    for version in [
        3,
        4,
        5,
        6,
        7,
        FIRST_SLOTLESS_PROJECTION_SCHEMA,
        AGGREGATE_LAYOUT_PROJECTION_SCHEMA,
        PUBLIC_VIEW_PROJECTION_SCHEMA,
    ] {
        let entry = catalog.entry("mv.accelerator_projection", version).unwrap();
        let json: serde_json::Value = serde_json::from_str(entry.raw_schema()).unwrap();
        let fields = json["fields"].as_array().unwrap();
        for retained in ["storage_rows", "output_version"] {
            let field = fields.iter().find(|f| f["name"] == retained).unwrap();
            assert_eq!(field["type"][0], serde_json::json!("null"));
        }
    }
    assert!(catalog.entry("mv.definition", 4).is_err());
    assert!(catalog.entry("mv.refresh", 5).is_err());
    assert!(catalog.entry("mv.partition_state", 1).is_err());
}

#[test]
fn accelerator_preserves_the_exact_public_view_pointer() {
    use crate::persistence::keyed_documents::MvPublicViewObservation;
    use novarocks_spi::connector::{
        ConnectorIcebergViewVersion, ConnectorViewIdentity, DocumentIdentity,
    };

    let stored = projection();
    let mut dto = projection_dto(&stored);
    let catalog = stored.facts.source_revision().target.instance_id.clone();
    let pointer = MvPublicViewObservation {
        identity: ConnectorViewIdentity {
            instance_id: catalog.clone(),
            namespace: "public_schema".into(),
            view: "v".into(),
        },
        version: ConnectorIcebergViewVersion {
            uuid: [19; 16],
            version_id: 41,
        },
        definition_digest: [23; 32],
        root_binding: DocumentIdentity::from_bytes([29; 32]),
    };
    dto.public_view = Some((&pointer).into());
    let value = encode_record(MvRecordKind::Projection, Uuid::now_v7(), &dto).unwrap();
    let key = projection_by_id_key(stored.mv_id).unwrap();
    let decoded: DecodedMvRecord<StoredMvProjectionAvro> = decode_record(&key, &value).unwrap();
    assert_eq!(
        decoded.value.public_view.unwrap().decode(catalog).unwrap(),
        pointer
    );
}

#[test]
fn canonical_root_rejects_tampered_output_payload_and_missing_document() {
    let expected = projection();
    let key = projection_by_id_key(expected.mv_id).unwrap();
    let mut dto = projection_dto(&expected);
    dto.output_version.as_mut().unwrap().payload =
        serde_bytes::ByteBuf::from(b"different-output".to_vec());
    let value = encode_record(MvRecordKind::Projection, Uuid::now_v7(), &dto).unwrap();
    assert!(
        decode_keyed_projection(&key, &value)
            .unwrap_err()
            .contains("keyed MV cache source revision does not match exact document facts")
    );
    let mut dto = projection_dto(&expected);
    dto.configuration.clear();
    let value = encode_record(MvRecordKind::Projection, Uuid::now_v7(), &dto).unwrap();
    assert!(decode_keyed_projection(&key, &value).is_err());
}

#[test]
fn projection_rejects_an_unbound_or_malformed_aggregate_layout() {
    use crate::persistence::{
        aggregate_state::{AggregateStateHash, AggregateStateLayout, AggregateStateRelation},
        codec::encode_aggregate_state_layout,
    };
    let expected = projection();
    let key = projection_by_id_key(expected.mv_id).unwrap();
    let mut dto = projection_dto(&expected);
    let layout = AggregateStateLayout {
        hash: AggregateStateHash::NativeExchangeV1,
        relation_id_field: 1,
        group_hash_field: 2,
        relations: vec![AggregateStateRelation {
            relation_id: 1,
            group_keys: vec![],
            calls: vec![],
            row_count_field: 3,
        }],
    };
    dto.aggregate_layout = Some(serde_bytes::ByteBuf::from(
        encode_aggregate_state_layout(&layout).unwrap().into_bytes(),
    ));
    let row = encode_record(MvRecordKind::Projection, Uuid::now_v7(), &dto).unwrap();
    assert_eq!(
        decode_keyed_projection(&key, &row).unwrap_err(),
        "nonaggregate keyed MV cache carries an aggregate state layout"
    );
    dto.aggregate_layout = Some(serde_bytes::ByteBuf::from(vec![0]));
    let row = encode_record(MvRecordKind::Projection, Uuid::now_v7(), &dto).unwrap();
    let error = decode_record::<super::StoredMvProjectionAvro>(&key, &row).unwrap_err();
    assert!(error.contains("field number zero is invalid"));
}

#[test]
fn projection_preflight_refuses_a_huge_avro_byte_declaration_before_owned_decode() {
    let expected = projection();
    let key = projection_by_id_key(expected.mv_id).unwrap();
    let value = encode_keyed_projection(Uuid::now_v7(), &expected).unwrap();
    let mut bytes = value.as_bytes().to_vec();
    let fingerprint_len = u16::from_be_bytes(bytes[10..12].try_into().unwrap()) as usize;
    let payload_start = 12 + fingerprint_len + 16 + 4;
    // mv_id=7, then a positive i64::MAX byte length, with no byte payload.
    let mut payload = vec![14, 0xfe];
    payload.extend_from_slice(&[0xff; 8]);
    payload.push(1);
    bytes.truncate(payload_start);
    bytes[payload_start - 4..payload_start].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&payload);
    let value = Value::try_from(Bytes::from(bytes)).unwrap();
    assert_eq!(
        decode_keyed_projection(&key, &value).unwrap_err(),
        "MV Accelerator Avro bytes are truncated"
    );
}

#[test]
fn dependency_decode_preflights_avro_lengths() {
    let root = projection();
    let relation = &root.facts.binding().occurrences[0];
    let dependency = crate::persistence::dependency::StoredMvDependency {
        downstream_mv_id: root.mv_id,
        occurrence_id: relation.occurrence_id,
        upstream_object_id: serde_bytes::ByteBuf::from(relation.object_id.as_bytes().to_vec()),
        upstream: MvDependencyObjectRef {
            catalog: Some(relation.catalog_at_binding.clone()),
            database_or_namespace: relation.namespace_at_binding.clone(),
            name: relation.relation_at_binding.clone(),
            object_type: MvDependencyObjectType::Unclassified,
            storage_engine: MvDependencyStorageEngine::Unclassified,
        },
        created_at_ms: root.facts.definition().created_at_ms,
    };
    let key = super::super::key::dependency_by_downstream_key(
        root.mv_id,
        &dependency.upstream,
        dependency.occurrence_id,
    )
    .unwrap();
    let value = encode_record(MvRecordKind::Dependency, Uuid::now_v7(), &dependency).unwrap();
    assert_eq!(
        super::decode_dependency(&key, &value).unwrap().value,
        dependency
    );
    let mut bytes = value.as_bytes().to_vec();
    let fingerprint_len = u16::from_be_bytes(bytes[10..12].try_into().unwrap()) as usize;
    let payload_start = 12 + fingerprint_len + 16 + 4;
    // Small integers followed by an i64::MAX byte declaration, no owned Avro
    // decoder or allocation receives this malformed length.
    let mut payload = vec![14, 0, 0xfe];
    payload.extend_from_slice(&[0xff; 8]);
    payload.push(1);
    bytes.truncate(payload_start);
    bytes[payload_start - 4..payload_start].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&payload);
    let value = Value::try_from(Bytes::from(bytes)).unwrap();
    assert_eq!(
        super::decode_dependency(&key, &value).unwrap_err(),
        "MV Accelerator Avro bytes are truncated"
    );
}

#[test]
fn keyed_projection_requires_binding_and_preserves_file_total_semantics() {
    let expected = projection();
    let key = projection_by_id_key(expected.mv_id).unwrap();
    let mut missing = projection_dto(&expected);
    missing.binding = None;
    let value = encode_record(MvRecordKind::Projection, Uuid::now_v7(), &missing).unwrap();
    assert!(decode_keyed_projection(&key, &value).is_err());
    let mut negative = projection_dto(&expected);
    negative.current_delete_files = Some(-1);
    let value = encode_record(MvRecordKind::Projection, Uuid::now_v7(), &negative).unwrap();
    assert!(
        decode_keyed_projection(&key, &value)
            .unwrap_err()
            .contains("negative cached file total")
    );
    let mut altered_source = projection_dto(&expected);
    altered_source.source_revision.metadata_version.digest = "00".repeat(32);
    let value = encode_record(MvRecordKind::Projection, Uuid::now_v7(), &altered_source).unwrap();
    assert!(decode_keyed_projection(&key, &value).is_err());
}

#[test]
fn projection_preserves_history_and_decodes_retired_row_identity() {
    use crate::persistence::keyed_documents::{
        MvKeyedDocumentProjection, keyed_view_fixture, resolve_current_keyed_documents,
    };
    let (catalog, view) = keyed_view_fixture(Some(17), false);
    let mut original = StoredKeyedMvProjection {
        mv_id: 7,
        facts: MvKeyedDocumentProjection::try_from_current(
            resolve_current_keyed_documents(view.clone(), catalog.clone()).unwrap(),
        )
        .unwrap(),
    };
    let key = projection_by_id_key(original.mv_id).unwrap();
    let new = encode_keyed_projection(Uuid::now_v7(), &original).unwrap();
    assert_eq!(
        decode_keyed_projection(&key, &new)
            .unwrap()
            .value
            .facts
            .never_published,
        Some(true)
    );

    use crate::persistence::keyed_documents::MvCurrentDataEligibility;
    assert_eq!(
        decode_keyed_projection(&key, &new)
            .unwrap()
            .value
            .facts
            .data_eligibility(),
        Some(MvCurrentDataEligibility::NeverPublished),
    );
    for version in [5, 6, 7, FIRST_SLOTLESS_PROJECTION_SCHEMA] {
        let schema = schema_catalog()
            .unwrap()
            .entry("mv.accelerator_projection", version)
            .unwrap();
        let datum = apache_avro::to_value(projection_dto(&original)).unwrap();
        let apache_avro::types::Value::Record(mut fields) = datum else {
            unreachable!()
        };
        fields.retain(|(name, _)| {
            name != "aggregate_layout"
                && (version >= 7 || name != "data_eligibility")
                && (version >= 6 || name != "never_published")
        });
        if version < FIRST_SLOTLESS_PROJECTION_SCHEMA {
            let (_, apache_avro::types::Value::Record(source)) = fields
                .iter_mut()
                .find(|(name, _)| name == "source_revision")
                .unwrap()
            else {
                unreachable!()
            };
            source.push((
                "deployment_owner".into(),
                apache_avro::types::Value::String("old-owner".into()),
            ));
            source.push((
                "process_incarnation".into(),
                apache_avro::types::Value::String("old-process".into()),
            ));
        }
        let payload =
            apache_avro::to_avro_datum(schema.schema(), apache_avro::types::Value::Record(fields))
                .unwrap();
        let fingerprint = schema.fingerprint().as_bytes();
        let mut envelope = new.as_bytes()[..6].to_vec();
        envelope.extend_from_slice(&schema.id().to_be_bytes());
        envelope.extend_from_slice(&(fingerprint.len() as u16).to_be_bytes());
        envelope.extend_from_slice(fingerprint);
        envelope.extend_from_slice(Uuid::now_v7().as_bytes());
        envelope.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        envelope.extend_from_slice(&payload);
        let legacy = Value::try_from(Bytes::from(envelope)).unwrap();
        if version == FIRST_SLOTLESS_PROJECTION_SCHEMA {
            assert_eq!(
                decode_keyed_projection(&key, &legacy).unwrap().value,
                original
            );
            continue;
        }
        let ProjectionRow::Retired { mv_id, source } =
            super::decode_projection_row(&key, &legacy).unwrap().value
        else {
            panic!("a retired row cannot become a Ready projection")
        };
        assert_eq!(mv_id, original.mv_id);
        assert_eq!(source.as_ref(), original.facts.source_revision());
        assert!(decode_keyed_projection(&key, &legacy).is_err());
    }

    let mut same_zero_totals = view;
    same_zero_totals.before_first_data_publication = false;
    original.facts = MvKeyedDocumentProjection::try_from_current(
        resolve_current_keyed_documents(same_zero_totals, catalog).unwrap(),
    )
    .unwrap();
    let unattributed = encode_keyed_projection(Uuid::now_v7(), &original).unwrap();
    let decoded = decode_keyed_projection(&key, &unattributed).unwrap().value;
    assert_eq!(decoded.facts.never_published, Some(false));
    assert!(decoded.facts.publication().is_none());
}
