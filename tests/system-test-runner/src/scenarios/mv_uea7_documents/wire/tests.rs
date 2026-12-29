// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use super::*;

#[test]
fn aggregate_state_wire_proves_enveloped_snapshots_and_ordered_original_objects() {
    const LEFT: &[u8] = b"12798205-27c0-4ddd-aa9b-ebf014c64000";
    const RIGHT: &[u8] = b"12798205-27c0-4ddd-aa9b-ebf014c64001";
    fn field(tag: u8, value: &[u8], out: &mut Vec<u8>) {
        out.push(tag << 3 | 2);
        encode_varint(value.len() as u64, out);
        out.extend_from_slice(value);
    }
    fn fact(format: &[u8], value: &[u8]) -> Vec<u8> {
        let mut fact = b"NRMVFCT1\x00\x07iceberg".to_vec();
        fact.extend_from_slice(&(format.len() as u16).to_be_bytes());
        fact.extend_from_slice(format);
        fact.extend_from_slice(&[0, 1]);
        fact.extend_from_slice(&(value.len() as u16).to_be_bytes());
        fact.extend_from_slice(value);
        fact
    }
    fn vector(snapshot: i64, bare: bool, wrong_kind: bool) -> Vec<u8> {
        let mut vector = Vec::new();
        for (ordinal, uuid) in [(0, LEFT), (1, RIGHT)] {
            let mut endpoint = if wrong_kind {
                vec![10, 1, ordinal]
            } else {
                vec![8, ordinal]
            };
            field(2, &fact(b"connector-table-object-id", uuid), &mut endpoint);
            let mut value = vec![1];
            value.extend_from_slice(&(snapshot + i64::from(ordinal)).to_be_bytes());
            let enveloped = fact(b"connector-snapshot-id", &value);
            field(3, if bare { &value } else { &enveloped }, &mut endpoint);
            field(1, &endpoint, &mut vector);
        }
        vector
    }
    fn frame(bare: bool, wrong_kind: bool) -> String {
        let revision = [3; 32];
        let mut payload = vec![8, 3];
        field(2, &[1; 16], &mut payload);
        payload.extend_from_slice(&[32, 1]);
        field(5, &[2; 32], &mut payload);
        let mut layout = Vec::new();
        field(1, &revision, &mut layout);
        field(2, &[4; 32], &mut layout);
        field(6, &layout, &mut payload);
        field(7, &vector(41, false, false), &mut payload);
        field(8, &vector(51, bare, wrong_kind), &mut payload);
        payload.extend([80, 10]); // T computed with V version 5.
        format!("2.{}.{}", hex(revision), URL_SAFE_NO_PAD.encode(payload))
    }
    let expected = [(0, LEFT), (1, RIGHT)];
    let original = frame(false, false);
    let result = aggregate_state_evidence(&original, &expected).unwrap();
    assert_eq!(result.format, 3);
    assert_eq!(result.view_version_id, 5);
    assert_eq!(result.reset_operation_id, None);
    let mut reset = record(&original).unwrap().payload;
    let version = reset.split_off(reset.len() - 2);
    field(9, &[8; 16], &mut reset);
    reset.extend(version);
    let encoded = |body: &[u8]| format!("2.{}.{}", hex([3; 32]), URL_SAFE_NO_PAD.encode(body));
    let after_reset = aggregate_state_evidence(&encoded(&reset), &expected).unwrap();
    assert_eq!(after_reset.format, 3);
    assert_eq!(after_reset.reset_operation_id, Some([8; 16]));
    assert_eq!(after_reset.to, [51, 52]);
    reset[1] = 1;
    assert!(aggregate_state_evidence(&encoded(&reset), &expected).is_err());
    assert_eq!(result.update, 1);
    assert_eq!(result.from.as_deref(), Some([41, 42].as_slice()));
    assert_eq!(result.to, [51, 52]);
    assert!(aggregate_state_evidence(&frame(true, false), &expected).is_err());
    assert!(aggregate_state_evidence(&frame(false, true), &expected).is_err());
    assert!(aggregate_state_evidence(&original, &[(1, RIGHT), (0, LEFT)]).is_err());
    assert!(aggregate_state_evidence(&original, &[(0, RIGHT), (1, LEFT)]).is_err());
    let wrong_layout = original.replacen(&hex([3; 32]), &hex([5; 32]), 1);
    assert!(aggregate_state_evidence(&wrong_layout, &expected).is_err());
}

#[test]
fn large_retained_version_crosses_former_inline_quotas_without_losing_identity() {
    let content = vec![b'x'; 196_609];
    let version = Version::new(
        "novarocks.mv",
        "interpretation",
        Format {
            owner: "novarocks.mv".into(),
            name: "interpretation".into(),
            version: 4,
        },
        vec![],
        &content,
    )
    .unwrap();
    let encoded = version.encoded().unwrap();
    assert!(encoded.len() > 65_536);
    let mut metadata = graph_fixture();
    let key = format!("{PREFIX}rev.{}", version.id);
    metadata["properties"][&key] = serde_json::json!(encoded);
    let graph = Graph::from_metadata(&metadata).unwrap();
    assert!(graph.private_bytes > 262_144);
    assert_eq!(graph.versions[&version.id].bytes().unwrap(), content);

    let encoded = metadata["properties"][&key].as_str().unwrap();
    metadata["properties"][&key] = serde_json::json!(encoded.replacen("eHh4", "eHh5", 1));
    assert!(Graph::from_metadata(&metadata).is_err());
}

#[test]
fn large_publication_keeps_all_ordered_positions() {
    let mut payload = vec![9];
    payload.extend_from_slice(&[0x11; 16]);
    payload.extend_from_slice(&7u64.to_be_bytes());
    for _ in 0..1024 {
        payload.extend([10, 2, 8, 34]);
    }
    payload.extend([18, 2, 24, 0]);
    assert!(payload.len() > 4_096);
    let binding = "a".repeat(64);
    let framed = record_frame(&binding, &payload);
    let decoded = record(&framed).unwrap();
    assert_eq!(decoded.binding.as_deref(), Some(binding.as_str()));
    assert_eq!(decoded.payload, payload);
    let publication = compact_publication(&decoded.payload, false).unwrap();
    assert_eq!(publication.inputs, vec![Some(17); 1024]);
    assert_eq!(publication.rows, 7);
}

#[test]
fn publication_snapshot_endpoints_distinguish_empty_and_signed_ids() {
    let mut p = vec![9];
    p.extend([1; 16]);
    p.extend(42_u64.to_be_bytes());
    p.extend(bytes("0a0210010a0208540a0b08ffffffffffffffffff0112021800"));
    let observed = compact_publication(&p, false).unwrap();
    assert_eq!(observed.inputs, [None, Some(42), Some(i64::MIN)]);
    p[28] = 0;
    assert!(compact_publication(&p, false).is_err());
}

fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}
fn fixture_bytes(tag: u8, value: &[u8], out: &mut Vec<u8>) {
    encode_varint(u64::from(tag) << 3 | 2, out);
    encode_varint(value.len() as u64, out);
    out.extend_from_slice(value);
}

fn binding_fixture(qualifiers: &[&[u8]]) -> Vec<u8> {
    let choices = qualifiers
        .iter()
        .map(|&q| (q, b"\x08\x01".as_slice()))
        .collect::<Vec<_>>();
    binding_with_choices(&choices, None)
}

fn binding_with_choices(choices: &[(&[u8], &[u8])], dependency: Option<&[u8]>) -> Vec<u8> {
    let mut b = vec![8, 8];
    for (index, &(qualifier, choice)) in choices.iter().enumerate() {
        let mut occurrence = vec![8, u8::try_from(index).unwrap()];
        for (tag, value) in [
            (2, b"catalog".as_slice()),
            (3, b"ns".as_slice()),
            (4, b"base".as_slice()),
            (5, qualifier),
            (6, b"NRMVFCT1\0\x07iceberg\0\x19connector-table-object-id\0\x01\0\x2484cdf20d-5e9f-48f6-af99-120746355e57".as_slice()),
        ] {
            fixture_bytes(tag, value, &mut occurrence);
        }
        occurrence.extend(bytes(
            "42240a07696365626572671215636f6e6e6563746f722d736e617073686f742d696418012009",
        ));
        for (tag, value) in [
            (9, b"object-fact".as_slice()),
            (10, b"path-fact".as_slice()),
            (11, b"type-fact".as_slice()),
            (12, b"declarations-fact".as_slice()),
            (14, b"occurrence-fact".as_slice()),
            (16, &[0x18, 1]),
            (17, choice),
        ] {
            fixture_bytes(tag, value, &mut occurrence);
        }
        if dependency.is_some() {
            fixture_bytes(18, &[0], &mut occurrence);
        }
        fixture_bytes(3, &occurrence, &mut b);
    }
    b.extend(bytes("22120800120576616c75651a07696e7465676572"));
    if let Some(dep) = dependency {
        fixture_bytes(5, dep, &mut b);
    }
    let mut digests = Vec::new();
    for (tag, byte) in [(1, b'r'), (2, b'd'), (3, b'o')] {
        fixture_bytes(tag, &[byte; 32], &mut digests);
    }
    fixture_bytes(6, &digests, &mut b);
    let mut view = Vec::new();
    fixture_bytes(2, &[9; 16], &mut view);
    fixture_bytes(4, &[16, 1, 24, 0, 40, 0], &mut view);
    fixture_bytes(5, &[8, 1], &mut view);
    view.extend([0x30, 0]);
    fixture_bytes(8, &view, &mut b);
    b
}

#[test]
fn independent_b_and_p_match_frozen_manual_vectors() {
    let b = binding_fixture(&[b"left", b"right"]);
    let p = bytes("091111111111111111111111111111111100000000000000070a0208220a02082212021800");
    assert_eq!(binding_bounds(&b).unwrap(), [9, 9]);
    let visibility = [0x82, 0x01, 0x02, 0x18, 0x01];
    let offset = b
        .windows(visibility.len())
        .position(|v| v == visibility)
        .unwrap();
    for invalid in [[0x08, 1], [0x10, 2], [0x18, 0], [0x18, 2]] {
        let mut damaged = b.clone();
        damaged[offset + 3..offset + 5].copy_from_slice(&invalid);
        assert!(
            binding_bounds(&damaged).is_err(),
            "accepted B8 visibility {invalid:?}"
        );
    }
    let mut wrong_kind = vec![10, 1, 1];
    wrong_kind.extend_from_slice(&b[2..]);
    assert!(binding_bounds(&wrong_kind).is_err());
    let state = RefreshState::from_summary_text(REFRESH).unwrap();
    let observed = verify_binding(&b, &p, &state).unwrap();
    assert_eq!(observed.rows, 7);
    assert_eq!(observed.inputs, [Some(17), Some(17)]);
    assert!(verify_binding(&binding_fixture(&[b"left"]), &p, &state).is_err());
    for end in 0..p.len() {
        assert!(compact_publication(&p[..end], false).is_err());
    }
    let mut trailing = p;
    trailing.push(0);
    assert!(compact_publication(&trailing, false).is_err());
}
#[test]
fn independent_semantic_identity_matches_spi_manual_golden() {
    let v = Version::new(
        "novarocks.mv",
        "definition",
        Format {
            owner: "novarocks.mv".into(),
            name: "definition".into(),
            version: 1,
        },
        vec![],
        b"abc",
    )
    .unwrap();
    assert_eq!(
        v.id,
        "b4e51690c34c67348567bf924b8bb5d41ed7f2dc43621d985e352facb425b17e"
    );
    assert_eq!(
        record_frame(&v.id, b"abc"),
        "2.b4e51690c34c67348567bf924b8bb5d41ed7f2dc43621d985e352facb425b17e.YWJj"
    );
}
#[test]
fn noncanonical_marker_envelope_is_rejected() {
    let marker = Marker::late().unwrap();
    let encoded = marker.encoded().unwrap();
    let _: Marker = canonical(&encoded).unwrap();
    assert!(canonical::<Marker>(&format!(" {encoded}")).is_err());
}
fn interpretation_fixture(schema: u8) -> Vec<u8> {
    let d = definition_revision([&[b'r'; 32], &[b'd'; 32], &[b'o'; 32]], None).unwrap();
    let mut l = vec![8, 5];
    fixture_bytes(2, &d, &mut l);
    l.extend([34, 0, 74, 3, 10, 1, schema]);
    l
}

// Child application payloads are opaque here: this scaffold exercises
// identity/reference interpretation, not execution or management authority.
const REFRESH: &str = r#"{"view-uuid":"09090909-0909-0909-0909-090909090909","view-version-id":1,"refresh-start-timestamp-ms":42,"source-states":[{"type":"table","catalog":"catalog","namespace":["ns"],"name":"base","uuid":"84cdf20d-5e9f-48f6-af99-120746355e57","ref":"main","snapshot-id":17}]}"#;

fn graph_fixture() -> Value {
    let format = |name: &str, version| Format {
        owner: "novarocks.mv".into(),
        name: name.into(),
        version,
    };
    let l = Version::new(
        "novarocks.mv",
        "interpretation",
        format("interpretation", 5),
        vec![],
        &interpretation_fixture(1),
    )
    .unwrap();
    let m = Version::new(
        "novarocks.mv",
        "mapping",
        format("mapping", 1),
        vec![],
        &bytes(concat!(
            "0801124e080012056669656c641a07696e7465676572220c73746f726167652d747970652a07656e636f646572320764",
            "65636f6465723a07636f6e74656e7440014800520b6465636c61726174696f6e5803",
        )),
    )
    .unwrap();
    let b = Version::new(
        "novarocks.mv",
        "binding",
        format("binding", 8),
        vec![
            Reference {
                rel: "interpretation".into(),
                id: l.id.clone(),
            },
            Reference {
                rel: "mapping".into(),
                id: m.id.clone(),
            },
        ],
        &binding_fixture(&[b"source"]),
    )
    .unwrap();
    let mut c = Slot {
        v: 2,
        owner: "novarocks.mv".into(),
        name: "configuration".into(),
        format: format("configuration", 3),
        writer: None,
        content: String::new(),
        digest: String::new(),
    };
    c.replace_content(&[8, 1, 16, 1, 24, 0]).unwrap();
    let p = bytes("091111111111111111111111111111111100000000000000070a02082212021800");
    let refresh = REFRESH;
    serde_json::json!({"properties":{(l.key()):l.encoded().unwrap(),(m.key()):m.encoded().unwrap(),(b.key()):b.encoded().unwrap(),(ROOT):b.id,(CONFIG):c.encoded().unwrap()},"current-snapshot-id":1,"snapshots":[{"snapshot-id":1,"summary":{"operation":"append","total-data-files":"1","total-delete-files":"0",(RECORD):record_frame(&b.id,&p),(REFRESH_STATE):refresh}}]})
}
#[test]
fn current_corruption_names_the_key_and_history_is_only_diagnostic() {
    let mut metadata = graph_fixture();
    let first = Graph::from_metadata(&metadata).unwrap();
    let old_l = &first.versions[&first.interpretation];
    let new_l = Version::new(
        &old_l.owner,
        &old_l.name,
        old_l.format.clone(),
        old_l.refs.clone(),
        &interpretation_fixture(2),
    )
    .unwrap();
    let old_b = &first.versions[&first.binding];
    let new_b = Version::new(
        &old_b.owner,
        &old_b.name,
        old_b.format.clone(),
        vec![
            Reference {
                rel: "interpretation".into(),
                id: new_l.id.clone(),
            },
            Reference {
                rel: "mapping".into(),
                id: first.mapping.clone(),
            },
        ],
        &old_b.bytes().unwrap(),
    )
    .unwrap();
    metadata["properties"][new_l.key()] = serde_json::json!(new_l.encoded().unwrap());
    metadata["properties"][new_b.key()] = serde_json::json!(new_b.encoded().unwrap());
    let p = first.snapshots[0].1.as_ref().unwrap();
    let mut current = metadata["snapshots"][0].clone();
    current["snapshot-id"] = serde_json::json!(2);
    current["summary"][RECORD] = serde_json::json!(record_frame(&new_b.id, &p.payload));
    metadata["snapshots"].as_array_mut().unwrap().push(current);
    metadata["current-snapshot-id"] = serde_json::json!(2);
    metadata["properties"]
        .as_object_mut()
        .unwrap()
        .remove(&old_l.key());
    let graph = Graph::from_metadata(&metadata).unwrap();
    assert_eq!(graph.binding, new_b.id);
    assert_eq!(graph.diagnostics.len(), 1);
    // A dangling root does not replace the actual current record's binding.
    metadata["properties"]
        .as_object_mut()
        .unwrap()
        .remove(&old_b.key());
    assert!(Graph::from_metadata(&metadata).is_ok());
    let key = new_l.key();
    metadata["properties"].as_object_mut().unwrap().remove(&key);
    assert!(format!("{:#}", Graph::from_metadata(&metadata).unwrap_err()).contains(&key));
}
#[test]
fn replace_copies_are_ignored_and_no_publication_stops_at_first_data_snapshot() {
    let mut metadata = graph_fixture();
    metadata["snapshots"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "snapshot-id":2,"parent-snapshot-id":1,
            "summary":{"operation":"replace",(RECORD):"invalid",(REFRESH_STATE):false}
        }));
    metadata["current-snapshot-id"] = serde_json::json!(2);
    let graph = Graph::from_metadata(&metadata).unwrap();
    assert_eq!(graph.current, Some(2));
    assert_eq!(graph.publication, Some(1));
    let summary = &mut metadata["snapshots"][1]["summary"];
    summary["operation"] = serde_json::json!("delete");
    summary.as_object_mut().unwrap().remove(RECORD);
    assert!(Graph::from_metadata(&metadata).is_err());
    metadata["snapshots"][1]["summary"]
        .as_object_mut()
        .unwrap()
        .remove(REFRESH_STATE);
    assert!(
        Graph::from_metadata(&metadata)
            .unwrap()
            .publication
            .is_none()
    );
    metadata["current-snapshot-id"] = Value::Null;
    metadata["snapshots"] = serde_json::json!([]);
    assert!(Graph::from_metadata(&metadata).is_ok());
}
#[test]
fn noncanonical_version_and_unknown_private_key_are_rejected() {
    let mut metadata = graph_fixture();
    let graph = Graph::from_metadata(&metadata).unwrap();
    let key = graph.versions[&graph.interpretation].key();
    let encoded = metadata["properties"][&key].as_str().unwrap().to_string();
    metadata["properties"][&key] = serde_json::json!(format!("{encoded} "));
    assert!(format!("{:#}", Graph::from_metadata(&metadata).unwrap_err()).contains(&key));
    let mut metadata = graph_fixture();
    metadata["properties"]["novarocks.doc.v2.unknown.test"] = serde_json::json!("value");
    assert!(
        format!("{:#}", Graph::from_metadata(&metadata).unwrap_err())
            .contains("novarocks.doc.v2.unknown.test")
    );
}

#[test]
fn nested_sources_project_five_choices_but_not_private_policy_storage() {
    use novarocks_cluster_harness::mv_snapshot_oracle::PolicySource;
    use serde_json::json;

    let mut view = Vec::new();
    fixture_bytes(4, b"catalog", &mut view);
    fixture_bytes(5, b"sales.a", &mut view);
    fixture_bytes(5, b"china", &mut view);
    fixture_bytes(6, b"upstream", &mut view);
    fixture_bytes(7, &[0xaa; 16], &mut view);
    view.extend([64, 6]); // Signed version 3.
    let binding = binding_with_choices(
        &[
            (b"empty", &[8, 1]),
            (b"branch", b"\x1a\x03dev"),
            (b"tag", b"\x22\x03tag"),
            (b"fixed", &[16, 34]),
            (b"time", &[40, 0]),
        ],
        Some(&view),
    );

    let mut p = vec![9];
    p.extend([1; 16]);
    p.extend(0u64.to_be_bytes());
    p.extend(bytes("0a0210010a0208220a0208220a0208220a020824"));
    let mut storage = Vec::new();
    fixture_bytes(1, b"catalog", &mut storage);
    fixture_bytes(2, b"ns", &mut storage);
    fixture_bytes(3, b"hidden", &mut storage);
    fixture_bytes(4, &[0xbb; 16], &mut storage);
    fixture_bytes(7, &[8, 46], &mut storage);
    let mut policy = Vec::new();
    fixture_bytes(1, &storage, &mut policy);
    policy.extend([24, 0]);
    fixture_bytes(2, &policy, &mut p);

    let mut expected: Value = serde_json::from_str(REFRESH).unwrap();
    let mut fixed = expected["source-states"][0].clone();
    let mut empty = fixed.clone();
    empty.as_object_mut().unwrap().remove("snapshot-id");
    let mut dev = fixed.clone();
    dev["ref"] = json!("dev");
    fixed.as_object_mut().unwrap().remove("ref");
    let mut time = fixed.clone();
    time["snapshot-id"] = json!(18);
    expected["source-states"] = json!([time,dev,empty,fixed,{
        "type":"view","catalog":"catalog","namespace":["sales.a","china"],"name":"upstream",
        "uuid":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","version-id":3
    }]);
    let state = RefreshState::from_summary_text(&expected.to_string()).unwrap();
    let seen = verify_binding(&binding, &p, &state).unwrap();
    assert_eq!(seen.inputs, [None, Some(17), Some(17), Some(17), Some(18)]);
    assert!(matches!(
        &seen.policy_sources[..],
        [PolicySource::Storage {
            snapshot_id: 23,
            ..
        }]
    ));

    // The public set still contains 17 and 18 after changing this fixed input.
    let mut conflict = p.clone();
    conflict[40] = 36;
    assert!(verify_binding(&binding, &conflict, &state).is_err());
    let mut illegal_empty = p.clone();
    illegal_empty[31..33].copy_from_slice(&[16, 1]);
    assert!(verify_binding(&binding, &illegal_empty, &state).is_err());
    expected["source-states"][4]["namespace"] = json!(["sales", "a", "china"]);
    let wrong = RefreshState::from_summary_text(&expected.to_string()).unwrap();
    assert!(verify_binding(&binding, &p, &wrong).is_err());
}
