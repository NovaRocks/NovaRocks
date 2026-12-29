// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use super::*;
use crate::persistence::test_support::sample_keyed_projection;
fn fixture() -> (BindingDocument, KeyedPublicationDocument) {
    let current = sample_keyed_projection(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(17),
    );
    (
        current.binding().clone(),
        current.publication().unwrap().clone(),
    )
}

fn decode(
    bytes: &[u8],
    b: &BindingDocument,
    p: &KeyedPublicationDocument,
) -> Result<KeyedPublicationDocument, MvDocumentError> {
    decode_publication_payload_with_state(
        bytes,
        p.definition_revision,
        p.interpretation_revision,
        b,
        p.refresh_state.as_ref().unwrap(),
    )
}
#[test]
fn binding_and_compact_publication_roundtrip_with_exact_fact_identities() {
    let (b, p) = fixture();
    let encoded = encode_binding(&b).unwrap();
    assert_eq!(&encoded.as_bytes()[..2], &[8, 8]);
    assert_eq!(decode_binding(encoded.as_bytes()).unwrap(), b);
    let bytes = encode_publication_payload(&p, &b).unwrap();
    assert_eq!(&bytes[..17], &[vec![9], vec![0x11; 16]].concat());
    assert_eq!(&bytes[17..25], &1u64.to_be_bytes());
    assert_eq!(&bytes[25..], &[0x0a, 2, 8, 34, 0x12, 2, 0x18, 0]);
    assert_eq!(decode(&bytes, &b, &p).unwrap(), p);
}

#[test]
fn cold_constant_view_distinguishes_no_publication_from_no_sources() {
    for snapshot in [None, Some(17)] {
        let mut fixture = crate::persistence::test_support::KeyedProjectionFixture::new(
            crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
            snapshot,
        );
        fixture.definition.query.effective_sql = "SELECT DECIMAL '1.00' AS amount".into();
        fixture.binding.occurrences.clear();
        fixture.binding.outputs[0].source_fields.clear();
        if let Some(publication) = &mut fixture.publication {
            publication.inputs.clear();
        }
        let cold = fixture.build().unwrap();
        assert_eq!(cold.never_published(), snapshot.is_none());
        assert!(cold.binding().occurrences.is_empty());
        assert_eq!(cold.publication().is_some(), snapshot.is_some());
        if let Some(publication) = cold.publication() {
            assert!(publication.inputs.is_empty());
            assert!(
                publication
                    .refresh_state
                    .as_ref()
                    .unwrap()
                    .source_states
                    .is_empty()
            );
        }
    }
}

#[test]
fn constant_and_unknown_only_bindings_need_no_synthetic_watermark() {
    let (mut binding, mut publication) = fixture();
    let original_state = publication.refresh_state.take().unwrap();
    binding.occurrences.clear();
    for output in &mut binding.outputs {
        output.source_fields.clear();
    }
    let view = binding.view.as_mut().unwrap();
    view.uses.clear();
    view.source_nodes.clear();
    let empty = encode_binding(&binding).unwrap();
    assert_eq!(decode_binding(empty.as_bytes()).unwrap(), binding);
    let inputs = MvPublicationInputs::freeze(&binding, &Default::default()).unwrap();
    let state = inputs
        .refresh_state(
            &binding,
            original_state.view_version_id,
            publication.publication_prepared_at_ms,
        )
        .unwrap();
    assert!(state.source_states.is_empty());
    publication.inputs.clear();
    publication.refresh_state = Some(state);
    let bytes = encode_publication_payload(&publication, &binding).unwrap();
    assert_eq!(decode(&bytes, &binding, &publication).unwrap(), publication);
    assert!(MvPublicationInputs::check_projection(&binding, &[], &original_state).is_err());

    let view = binding.view.as_mut().unwrap();
    view.unknown_sources = vec![
        UnknownSource {
            occurrence_id: 0,
            kind: UnknownSourceKind::System,
        },
        UnknownSource {
            occurrence_id: 1,
            kind: UnknownSourceKind::TableChanges,
        },
    ];
    let unknown = encode_binding(&binding).unwrap();
    assert_ne!(empty.revision(), unknown.revision());
    assert_eq!(decode_binding(unknown.as_bytes()).unwrap(), binding);
    assert!(
        decode(&bytes, &binding, &publication)
            .unwrap()
            .inputs
            .is_empty()
    );
    binding.view.as_mut().unwrap().unknown_sources[1].occurrence_id = 0;
    assert!(encode_binding(&binding).is_err());
}

#[test]
fn cross_catalog_binding_keeps_exact_endpoints_and_independent_policy_facts() {
    let (mut binding, mut p) = fixture();
    let original = binding.digests();
    let id = binding.occurrences[0].occurrence_id;
    let view = binding.view.as_mut().unwrap();
    view.unknown_sources.push(UnknownSource {
        occurrence_id: id,
        kind: UnknownSourceKind::CrossCatalog,
    });
    view.policy_applied = true;
    assert_ne!(binding.digests(), original);
    let encoded = encode_binding(&binding).unwrap();
    assert_eq!(decode_binding(encoded.as_bytes()).unwrap(), binding);
    let standard = p.refresh_state.as_ref().unwrap();
    let novarocks_connector_api::connector::ConnectorMvSourceState::Table {
        source,
        snapshot_id,
        ..
    } = &standard.source_states[0]
    else {
        panic!()
    };
    p.policy_sources = vec![PolicySource::Table {
        source: source.clone(),
        snapshot_id: *snapshot_id,
        selection: ReadSelection::Current,
    }];
    p.policy_freshness = PolicyFreshness::SYSTEM | PolicyFreshness::UNVERSIONED;
    let bytes = encode_publication_payload(&p, &binding).unwrap();
    assert_eq!(decode(&bytes, &binding, &p).unwrap(), p);
    p.refresh_state.as_mut().unwrap().source_states.clear();
    assert!(decode(&bytes, &binding, &p).is_err());
    assert!(encode_publication_payload(&p, &binding).is_err());
    binding.view.as_mut().unwrap().unknown_sources[0].kind = UnknownSourceKind::System;
    assert!(encode_binding(&binding).is_err());
}

#[test]
fn policy_provenance_is_required_but_independent_of_definition_identity() {
    let (mut b, _) = fixture();
    let original = b.clone();
    b.view.as_mut().unwrap().policy_applied = true;
    let marked = encode_binding(&b).unwrap();
    assert_ne!(
        marked.revision(),
        encode_binding(&original).unwrap().revision()
    );
    assert_eq!(decode_binding(marked.as_bytes()).unwrap(), b);
    assert_eq!(b.digests(), original.digests());
    assert_eq!(
        b.view_definition_revision(),
        original.view_definition_revision()
    );
    assert!(crate::freshness::mv_read_binding_matches(&original, &b));

    let mut damaged = proto::BindingDocument::decode(marked.as_bytes()).unwrap();
    damaged.view.as_mut().unwrap().policy_applied = None;
    assert!(matches!(
        decode_binding(&damaged.encode_to_vec()),
        Err(PersistenceCodecError::MissingField(
            "binding.view.policy_applied"
        ))
    ));
}

#[test]
fn private_policy_observations_keep_order_selection_and_independent_versions() {
    use novarocks_connector_api::connector::ConnectorMvSourceName;
    let (mut b, mut p) = fixture();
    b.view.as_mut().unwrap().policy_applied = true;
    let source = ConnectorMvSourceName {
        catalog: "ice".into(),
        namespace: vec!["security".into(), "sales".into()],
        name: "regions".into(),
        uuid: uuid::Uuid::from_bytes([8; 16]),
    };
    let original = p.clone();
    p.policy_sources = vec![
        PolicySource::View {
            source: ConnectorMvSourceName {
                name: "permitted".into(),
                uuid: uuid::Uuid::from_bytes([7; 16]),
                ..source.clone()
            },
            version_id: 3,
        },
        PolicySource::Table {
            source: source.clone(),
            snapshot_id: None,
            selection: ReadSelection::Current,
        },
        PolicySource::Storage {
            source: source.clone(),
            snapshot_id: 31,
        },
        PolicySource::Table {
            source: source.clone(),
            selection: ReadSelection::Tag("v".into()),
            snapshot_id: Some(31),
        },
        PolicySource::Table {
            source: source.clone(),
            selection: ReadSelection::Branch("dev".into()),
            snapshot_id: Some(31),
        },
        PolicySource::Table {
            source,
            snapshot_id: Some(31),
            selection: ReadSelection::TimestampMillis(123456),
        },
    ];
    let encoded = encode_publication_payload(&p, &b).unwrap();
    let decoded = decode(&encoded, &b, &p).unwrap();
    assert_eq!(decoded, p);
    assert_eq!(decoded.inputs, original.inputs);
    assert_eq!(decoded.refresh_state, original.refresh_state);
    for end in 25..encoded.len() {
        assert!(decode(&encoded[..end], &b, &p).is_err());
    }
    let PolicySource::Table { snapshot_id, .. } = &mut p.policy_sources[1] else {
        unreachable!()
    };
    *snapshot_id = Some(32);
    let advanced = encode_publication_payload(&p, &b).unwrap();
    assert_ne!(encoded, advanced);
    assert_eq!(decode(&advanced, &b, &p).unwrap(), p);
    for reason in [
        PolicyFreshness::NON_DETERMINISTIC,
        PolicyFreshness::UNVERSIONED,
        PolicyFreshness::NON_DETERMINISTIC | PolicyFreshness::CROSS_CATALOG,
    ] {
        p.policy_freshness = reason;
        let bytes = encode_publication_payload(&p, &b).unwrap();
        assert_eq!(decode(&bytes, &b, &p).unwrap(), p);
    }
    let mut bad = advanced;
    *bad.last_mut().unwrap() = 0x80;
    bad.push(1);
    assert!(decode(&bad, &b, &p).is_err());
}

#[test]
fn publication_matches_the_independent_policy_source_vector() {
    use novarocks_connector_api::connector::ConnectorMvSourceName;
    let (mut b, mut p) = fixture();
    b.view.as_mut().unwrap().policy_applied = true;
    p.logical_result_rows = Some(7);
    let source = |name: &str, id| ConnectorMvSourceName {
        catalog: "c".into(),
        namespace: vec!["n".into()],
        name: name.into(),
        uuid: uuid::Uuid::from_bytes([id; 16]),
    };
    p.policy_sources = vec![
        PolicySource::Table {
            source: source("t", 0xaa),
            snapshot_id: Some(12),
            selection: ReadSelection::Current,
        },
        PolicySource::View {
            source: source("v", 0xbb),
            version_id: 3,
        },
    ];
    p.policy_freshness = PolicyFreshness::NON_DETERMINISTIC;
    let expected = hex::decode(concat!(
        "091111111111111111111111111111111100000000000000070a0208221248",
        "0a250a016312016e1a01742210aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa2a081a02080122020818",
        "0a1d0a016312016e1a01762210bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb30061801"
    ))
    .unwrap();
    assert_eq!(encode_publication_payload(&p, &b).unwrap(), expected);
    assert_eq!(decode(&expected, &b, &p).unwrap(), p);
}

#[test]
fn historical_binding_preserves_exact_nested_iceberg_source_type() {
    use novarocks_connector_types::{
        ConnectorSourceType, IcebergSourcePrimitive as Primitive, IcebergSourceTypeNode as Node,
    };

    // A format-v2 binding carries an independently encoded source-type v1 fact.
    let bytes = hex::decode(concat!(
        "08021a9303080112036963651a0264622201742a017432354e524d56464354310007696365626572670019636f6e6e65",
        "63746f722d7461626c652d6f626a6563742d6964000100057461626c65380142240a07696365626572671215636f6e6e",
        "6563746f722d736e617073686f742d6964180120094a354e524d56464354310007696365626572670019636f6e6e6563",
        "746f722d7461626c652d6f626a6563742d6964000100057461626c65520570617468735a057479706573620c6465636c",
        "61726174696f6e736ac1010a0f0a010a1001180222067265636f726412ab01000000000000001d6e6f7661726f636b73",
        "2e696365626572672e736f757263652d7479706500000001000000000000000800000002000000030000000300000029",
        "00000000000000047575696401000000010000000e000000030000002a00000000000000056669786564000000000400",
        "00002b00000000010000000f0000000000000010000000030000002c0000000000000005707269636501000000010000",
        "000600000012000000021801720a6f6363757272656e6365220f080012067265636f72641a03726f7732660a205dcd23",
        "dce7354508eab09d07ab486330c555601f0cdd1285814485782bbe857812209356337f94ab866c177d632953722400c5",
        "104c9682605e619d9c488bbb0ea9451a20165ee6a2e97f8afc65ae70ccea3f987e9dc33b4f5a6b9cae1a723820b9b92f",
        "63",
    ))
    .unwrap();
    assert!(matches!(
        decode_binding(&bytes),
        Err(PersistenceCodecError::UnknownFormatVersion { version: 2, .. })
    ));
    let mut binding = fixture().0;
    let old = proto::BindingDocument::decode(bytes.as_slice()).unwrap();
    let path = &mut binding.occurrences[0].paths[0];
    path.leaf_type = ConnectorSourceType::from_canonical_bytes(
        old.occurrences[0].paths[0].leaf_type.as_deref().unwrap(),
    )
    .unwrap();
    path.nodes[0].kind = SourceNodeKind::Struct;
    path.nodes[0].required = true;
    path.whole_subtree = true;
    let bytes = encode_binding(&binding).unwrap().into_bytes();
    binding = decode_binding(&bytes).unwrap();
    let path = &binding.occurrences[0].paths[0];
    assert!(path.nodes[0].required);
    let ConnectorSourceType::Iceberg(source) = &path.leaf_type;
    assert_eq!(
        source.nodes(),
        &[
            Node::Struct { field_count: 3 },
            Node::Field {
                id: 41,
                name: "uuid".into(),
                required: true
            },
            Node::Primitive(Primitive::Uuid),
            Node::Field {
                id: 42,
                name: "fixed".into(),
                required: false
            },
            Node::List {
                element_id: 43,
                element_required: false
            },
            Node::Primitive(Primitive::Fixed(16)),
            Node::Field {
                id: 44,
                name: "price".into(),
                required: true
            },
            Node::Primitive(Primitive::Decimal {
                precision: 18,
                scale: 2
            }),
        ],
    );
    assert_eq!(encode_binding(&binding).unwrap().as_bytes(), bytes);
}

#[test]
fn compact_publication_rejects_truncation_trailing_presence_and_occurrence_mismatch() {
    let (b, p) = fixture();
    let bytes = encode_publication_payload(&p, &b).unwrap();
    for end in 0..bytes.len() {
        assert!(decode(&bytes[..end], &b, &p).is_err());
    }
    let mut bad = bytes.clone();
    bad.push(0);
    assert!(decode(&bad, &b, &p).is_err());
    for version in [0, 8, u8::MAX] {
        let mut bad = bytes.clone();
        bad[0] = version;
        assert!(decode(&bad, &b, &p).is_err());
    }
    let mut missing = p.clone();
    missing.logical_result_rows = None;
    assert!(encode_publication_payload(&missing, &b).is_err());
    let mut mismatch = p;
    mismatch.inputs.clear();
    assert!(encode_publication_payload(&mismatch, &b).is_err());
}

#[test]
fn binding_rejects_unknown_duplicate_and_oversized_format_fields() {
    let (mut b, _) = fixture();
    b.occurrences[0].data_version.max_value_bytes = 257;
    assert!(encode_binding(&b).is_err());
    let (b, _) = fixture();
    let mut bytes = encode_binding(&b).unwrap().into_bytes();
    bytes.extend_from_slice(&[8, 1]);
    assert!(decode_binding(&bytes).is_err());
    assert!(decode_binding(&[8, 2]).is_err());
}

#[test]
fn repeated_time_choices_keep_position_even_when_public_sets_agree() {
    let (mut binding, mut publication) = fixture();
    let base = binding.occurrences[0].clone();
    binding.occurrences = [1000, 2000, 3000]
        .into_iter()
        .enumerate()
        .map(|(offset, ms)| {
            let mut item = base.clone();
            item.occurrence_id += offset as u32;
            item.selection = ReadSelection::TimestampMillis(ms);
            item
        })
        .collect();
    let mut samples = Vec::new();
    for points in [[101, 101, 102], [101, 102, 102]] {
        let endpoints = points.map(Some);
        let inputs = MvPublicationInputs::restore(&binding, &endpoints).unwrap();
        let frozen = crate::persistence::test_support::fixture_inputs(&binding, &inputs);
        let mut state = frozen
            .refresh_state(&binding, 1, publication.publication_prepared_at_ms)
            .unwrap();
        assert_eq!(state.source_states.len(), 2);
        state.source_states.reverse();
        publication.inputs = inputs;
        publication.refresh_state = Some(state.clone());
        let bytes = encode_publication_payload(&publication, &binding).unwrap();
        let loaded = decode(&bytes, &binding, &publication).unwrap();
        assert_eq!(loaded, publication);
        assert_eq!(
            MvPublicationInputs::check_projection(&binding, &loaded.inputs, &state).unwrap(),
            endpoints
        );
        samples.push((bytes, state));
    }
    assert_eq!(samples[0].1, samples[1].1);
    assert_ne!(samples[0].0, samples[1].0);
    binding.occurrences[1].selection = ReadSelection::Snapshot(101);
    assert!(decode(&samples[0].0, &binding, &publication).is_ok());
    assert!(decode(&samples[1].0, &binding, &publication).is_err());
    binding.occurrences[1].selection = ReadSelection::Tag("archive".into());
    publication.refresh_state.as_mut().unwrap().view_uuid = uuid::Uuid::from_bytes([0x42; 16]);
    assert!(decode(&samples[0].0, &binding, &publication).is_err());
}

#[test]
fn every_choice_round_trips_without_moving_reference_ids_in_binding() {
    let (mut binding, _) = fixture();
    let mut digests = std::collections::BTreeSet::new();
    for choice in [
        ReadSelection::Current,
        ReadSelection::Branch("main".into()),
        ReadSelection::Tag("main".into()),
        ReadSelection::Snapshot(17),
        ReadSelection::TimestampMillis(-1),
    ] {
        binding.occurrences[0].selection = choice;
        let bytes = encode_binding(&binding).unwrap();
        assert_eq!(decode_binding(bytes.as_bytes()).unwrap(), binding);
        assert!(digests.insert(binding.digests().resolution.as_bytes().to_vec()));
    }
}
