// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use super::*;
use serde_json::json;
use wire::PublicationLayout::{AggregateState, Ordinary};

const GOLDEN_ID: &str = "b4e51690c34c67348567bf924b8bb5d41ed7f2dc43621d985e352facb425b17e";
const GOLDEN_VERSION: &str = r#"{"v":2,"owner":"novarocks.mv","name":"definition","format":{"owner":"novarocks.mv","name":"definition","version":1},"refs":[],"content":"YWJj","id":"b4e51690c34c67348567bf924b8bb5d41ed7f2dc43621d985e352facb425b17e"}"#;
const B_HEX: &str = "08021a920108011207636174616c6f671a026e732204626173652a046c65667432066f626a656374380142240a07696365626572671215636f6e6e6563746f722d736e617073686f742d6964180120094a0b6f626a6563742d666163745209706174682d666163745a09747970652d6661637462116465636c61726174696f6e732d66616374720f6f6363757272656e63652d666163741a930108021207636174616c6f671a026e732204626173652a05726967687432066f626a656374380142240a07696365626572671215636f6e6e6563746f722d736e617073686f742d6964180120094a0b6f626a6563742d666163745209706174682d666163745a09747970652d6661637462116465636c61726174696f6e732d66616374720f6f6363757272656e63652d6661637422120800120576616c75651a07696e746567657232660a207272727272727272727272727272727272727272727272727272727272727272122064646464646464646464646464646464646464646464646464646464646464641a206f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f";
const P_HEX: &str = "0111111111111111111111111111111111000000000000002a010000000000000007000200090100000000000000110009010000000000000011";
fn bytes(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixture.json")).unwrap()
}
fn frame(id: u8) -> String {
    let f = fixture();
    let mut raw = bytes(P_HEX);
    raw[1..17].fill(id);
    format!(
        "2.{}.{}",
        f["binding"].as_str().unwrap(),
        wire::base64url(&raw)
    )
}
fn snapshot(id: i64, parent: Option<i64>, operation: &str, frame: Option<String>) -> Value {
    let mut summary = json!({"operation":operation,"total-data-files":"1","total-delete-files":"0","total-records":"7","added-data-files":"0","added-records":"0"});
    if let Some(frame) = frame {
        summary[wire::PUBLICATION_KEY] = json!(frame);
    }
    if operation == "overwrite" {
        summary["added-data-files"] = json!("1");
        summary["deleted-data-files"] = json!("1");
    }
    let mut value = json!({"snapshot-id":id,"sequence-number":id,"summary":summary});
    if let Some(parent) = parent {
        value["parent-snapshot-id"] = json!(parent);
    }
    value
}
fn response(snapshots: Vec<Value>) -> Value {
    let mut f = fixture();
    let mut seen = BTreeSet::new();
    let mut latest_slot = None;
    for snapshot in &snapshots {
        let frame = snapshot["summary"][wire::PUBLICATION_KEY].as_str();
        if frame.is_none_or(|p| !seen.insert(p.to_string())) {
            latest_slot = snapshot["snapshot-id"].as_i64();
        }
    }
    if let Some(id) = latest_slot {
        f["properties"]["novarocks.doc.v2.slot.novarocks.mv~configuration"] =
            f["configuration_writers"][id.to_string()].clone();
    }
    let current = snapshots
        .last()
        .map(|s| s["snapshot-id"].clone())
        .unwrap_or(Value::Null);
    json!({"metadata":{"properties":f["properties"],"snapshots":snapshots,"current-snapshot-id":current,"refs":{"main":{"snapshot-id":current}}}})
}
#[test]
fn manual_version_identity_and_changed_rejections() {
    let key = format!("novarocks.doc.v2.rev.{GOLDEN_ID}");
    let mut p = json!({});
    p[&key] = json!(GOLDEN_VERSION);
    assert_eq!(
        wire::properties(&p).unwrap().versions[GOLDEN_ID].content,
        b"abc"
    );
    for raw in [
        format!(" {GOLDEN_VERSION}"),
        GOLDEN_VERSION.replace("YWJj", "YWJk"),
        GOLDEN_VERSION.replace("YWJj", "YWJj="),
        GOLDEN_VERSION.replace("\"v\":2", "\"v\":2,\"v\":2"),
    ] {
        p[&key] = json!(raw);
        assert!(wire::properties(&p).is_err());
    }
}
#[test]
fn manual_binding_and_compact_publication() {
    let raw = bytes(B_HEX);
    let b = wire::binding(&raw).unwrap().formats;
    assert_eq!(b.len(), 2);
    assert_eq!(b[0], b[1]);
    assert_eq!(b[0].provider, "iceberg");
    assert_eq!(b[0].name, "connector-snapshot-id");
    assert_eq!(b[0].version, 1);
    assert_eq!(b[0].maximum, 9);
    let p = wire::publication(&bytes(P_HEX), &b, Ordinary).unwrap();
    assert_eq!(p.id, [0x11; 16]);
    assert_eq!(p.rows, Some(7));
    assert!(wire::publication(&bytes(P_HEX), &b[..1], Ordinary).is_err());
    let mut trailing = bytes(P_HEX);
    trailing.push(0);
    assert!(wire::publication(&trailing, &b, Ordinary).is_err());
    let mut bounded = b.clone();
    bounded[0].maximum = 8;
    assert!(wire::publication(&bytes(P_HEX), &bounded, Ordinary).is_err());
    let mut unknown = bytes(B_HEX);
    unknown.extend([0x18, 1]);
    assert!(wire::binding(&unknown).is_err());
}

#[test]
fn large_inline_version_and_private_properties_keep_their_exact_content() {
    use sha2::{Digest, Sha256};

    // This size crosses the former document and private-property quotas;
    // it is a test input, not a supported-size declaration.
    let content = vec![b'x'; 196_609];
    let mut identity = Sha256::new();
    identity.update(b"novarocks-document-identity/v2\0");
    for part in ["novarocks.mv", "definition", "novarocks.mv", "definition"] {
        identity.update((part.len() as u32).to_be_bytes());
        identity.update(part.as_bytes());
    }
    identity.update(1u32.to_be_bytes());
    identity.update(0u32.to_be_bytes());
    identity.update((content.len() as u64).to_be_bytes());
    identity.update(&content);
    let id = wire::hex(&identity.finalize());
    let raw = GOLDEN_VERSION
        .replace("YWJj", &wire::base64url(&content))
        .replace(GOLDEN_ID, &id);
    assert!(raw.len() > 65_536);
    let key = format!("novarocks.doc.v2.rev.{id}");
    let mut properties = json!({});
    properties[&key] = json!(raw);
    let decoded = wire::properties(&properties).unwrap();
    assert!(decoded.private_bytes > 262_144);
    assert_eq!(decoded.versions[&id].content, content);

    let mut corrupt = properties;
    let raw = corrupt[&key].as_str().unwrap().to_string();
    corrupt[&key] = json!(raw.replacen("eHh4", "eHh5", 1));
    assert!(wire::properties(&corrupt).is_err());
}

#[test]
fn large_publication_keeps_the_binding_count_and_declared_value_bounds() {
    let formats = vec![wire::binding(&bytes(B_HEX)).unwrap().formats[0].clone(); 370];
    let mut payload = bytes(P_HEX)[..34].to_vec();
    payload.extend_from_slice(&370u16.to_be_bytes());
    for _ in &formats {
        payload.extend_from_slice(&9u16.to_be_bytes());
        payload.push(1);
        payload.extend_from_slice(&17i64.to_be_bytes());
    }
    assert!(payload.len() > 4_096);
    let framed = format!("2.{GOLDEN_ID}.{}", wire::base64url(&payload));
    let mut summary = json!({});
    summary[wire::PUBLICATION_KEY] = json!(framed);
    let records = wire::records(&summary).unwrap();
    let decoded = wire::record(&records[wire::PUBLICATION_KEY]).unwrap();
    assert_eq!(decoded.binding.as_deref(), Some(GOLDEN_ID));
    assert_eq!(decoded.payload, payload);
    assert_eq!(
        wire::publication(&decoded.payload, &formats, Ordinary)
            .unwrap()
            .rows,
        Some(7)
    );
    let mut narrower = formats;
    narrower[0].maximum = 8;
    assert!(wire::publication(&decoded.payload, &narrower, Ordinary).is_err());
}
#[test]
fn two_publications_share_binding_and_current_properties() {
    let r = response(vec![
        snapshot(1, None, "append", Some(frame(0x11))),
        snapshot(2, Some(1), "append", Some(frame(0x22))),
    ]);
    assert!(
        verify_graph(
            &r,
            &parse_expectation("ns.mv,publications=2,slot-changes=0").unwrap()
        )
        .is_ok()
    );
    let mut missing = r.clone();
    let key = format!(
        "novarocks.doc.v2.rev.{}",
        fixture()["interpretation"].as_str().unwrap()
    );
    missing["metadata"]["properties"]
        .as_object_mut()
        .unwrap()
        .remove(&key);
    assert!(
        verify_graph(
            &missing,
            &parse_expectation("ns.mv,publications=2").unwrap()
        )
        .unwrap_err()
        .to_string()
        .contains(&key)
    );
}
#[test]
fn carrying_snapshot_is_not_another_publication() {
    let r = response(vec![
        snapshot(1, None, "append", Some(frame(0x11))),
        snapshot(2, Some(1), "replace", Some(frame(0x11))),
    ]);
    assert!(
        verify_graph(
            &r,
            &parse_expectation("ns.mv,publications=1,slot-changes=1").unwrap()
        )
        .is_ok()
    );
    assert!(
        verify_graph(
            &r,
            &parse_expectation("ns.mv,publications=2,slot-changes=0").unwrap()
        )
        .is_err()
    );
    let mut wrong = r.clone();
    wrong["metadata"]["snapshots"][1]["summary"]["operation"] = json!("append");
    assert!(
        verify_graph(
            &wrong,
            &parse_expectation("ns.mv,publications=1,slot-changes=1").unwrap()
        )
        .is_err()
    );
}
#[test]
fn empty_first_slot_then_first_publication() {
    let mut empty = snapshot(1, None, "append", None);
    empty["summary"]["total-data-files"] = json!("0");
    empty["summary"]["total-records"] = json!("0");
    let r = response(vec![
        empty,
        snapshot(2, Some(1), "append", Some(frame(0x11))),
    ]);
    assert!(
        verify_graph(
            &r,
            &parse_expectation("ns.mv,publications=1,slot-changes=1").unwrap()
        )
        .is_ok()
    );
}
#[test]
fn new_publication_must_not_be_replace() {
    let r = response(vec![snapshot(1, None, "replace", Some(frame(0x11)))]);
    assert!(verify_graph(&r, &parse_expectation("ns.mv,publications=1").unwrap()).is_err());
}
#[test]
fn directives_reject_retired_and_duplicate_options() {
    assert!(parse_expectation("ns.mv,publications=2,deferred-sidecars-min=1").is_err());
    assert!(parse_expectation("ns.mv,publications=1,slot-changes=1,slot-changes=1").is_err());
    assert!(parse_expectation("ns.mv,publications=0,view=true,table-commits=1").is_err());
    assert!(parse_expectation("ns.mv,publications=0,view=true,table-commits=2").is_ok());
    assert!(parse_expectation("ns.mv,publications=1,slot-changes=2,table-commits=3").is_err());
    assert_eq!(
        parse_expectation("ns.mv,publications=1,slot-changes=2,table-commits=4")
            .unwrap()
            .slot_changes,
        2
    );
}
#[test]
fn logical_rows_are_distinct_from_physical_records() {
    let mut r = response(vec![snapshot(1, None, "append", Some(frame(0x11)))]);
    r["metadata"]["snapshots"][0]["summary"]["total-records"] = json!("9");
    assert!(
        verify_graph(
            &r,
            &parse_expectation("ns.mv,publications=1,logical-rows=7,total-records=9").unwrap()
        )
        .is_ok()
    );
    assert!(
        verify_graph(
            &r,
            &parse_expectation("ns.mv,publications=1,logical-rows=9,total-records=9").unwrap()
        )
        .is_err()
    );
}
#[test]
fn full_refresh_pairs_require_empty_delete_and_unique_marked_append() {
    const TABLE_UUID: Option<&str> = Some("22222222-2222-4222-8222-222222222222");
    const SESSION: &str = "01010101-0101-0101-0101-010101010101";
    let mut delete = snapshot(1, None, "delete", None);
    delete["summary"]["total-data-files"] = json!("0");
    delete["summary"]["total-records"] = json!("0");
    let mut nonce = [2u8; 16];
    nonce[6] = 0x72;
    nonce[8] = 0x82;
    delete["summary"][FULL_REFRESH_STAGE] = json!(
        json!({
            "version": 1,
            "table_uuid": TABLE_UUID,
            "operation_id": ([1u8; 16]),
            "attempt_ordinal": 0,
            "attempt_nonce": nonce,
            "asserted_parent": null,
            "delete_snapshot": 1,
            "append_snapshot": 2
        })
        .to_string()
    );
    let mut append = snapshot(2, Some(1), "append", Some(frame(1)));
    append["summary"]["novarocks.write.session.v1"] = json!(SESSION);
    let snapshots = BTreeMap::from([(1, &delete), (2, &append)]);
    assert_eq!(
        full_refresh_pairs(&snapshots, TABLE_UUID).unwrap(),
        (BTreeSet::from([1]), BTreeSet::from([2]))
    );

    let mut corrupt_delete = delete.clone();
    corrupt_delete["summary"][wire::PUBLICATION_KEY] = json!(frame(2));
    assert!(
        full_refresh_pairs(
            &BTreeMap::from([(1, &corrupt_delete), (2, &append)]),
            TABLE_UUID
        )
        .is_err()
    );
    let mut nonempty = delete.clone();
    nonempty["summary"]["total-records"] = json!("1");
    assert!(
        full_refresh_pairs(&BTreeMap::from([(1, &nonempty), (2, &append)]), TABLE_UUID).is_err()
    );
    let mut wrong_parent = append.clone();
    wrong_parent["parent-snapshot-id"] = json!(0);
    assert!(
        full_refresh_pairs(
            &BTreeMap::from([(1, &delete), (2, &wrong_parent)]),
            TABLE_UUID
        )
        .is_err()
    );
    let mut repeated_marker = snapshot(3, Some(2), "append", Some(frame(3)));
    repeated_marker["summary"]["novarocks.write.session.v1"] = json!(SESSION);
    assert!(
        full_refresh_pairs(
            &BTreeMap::from([(1, &delete), (2, &append), (3, &repeated_marker)]),
            TABLE_UUID
        )
        .is_err()
    );
}

#[test]
fn each_check_has_table_and_warehouse_document_prefixes() {
    let metadata = json!({"location":"s3://bucket/private/rest/_novarocks/ctas-staging/table"});
    let prefixes = document_prefixes(&metadata, "s3://bucket/private/rest").unwrap();
    assert_eq!(
        prefixes,
        [
            (
                "bucket",
                "private/rest/_novarocks/ctas-staging/table/metadata/novarocks-documents/".into()
            ),
            ("bucket", "private/rest/_novarocks/document-staging/".into())
        ]
    );
    assert!(document_prefixes(&metadata, "s3://bucket/other").is_err());
}
#[test]
fn manual_slot_and_marker_integrity() {
    let slot = r#"{"v":2,"owner":"novarocks.mv","name":"configuration","format":{"owner":"novarocks.mv","name":"definition","version":1},"writer":7,"content":"YWJj","digest":"cc51b62de09961dd9e155df07e266acbf053af1195934292386054f37fdfe689"}"#;
    let marker = r#"{"v":2,"owner":"fixture","name":"event","binding":"sample","format":{"owner":"fixture","name":"event","version":1},"content":"YWJj","digest":"807e706b547af96248eb6f7cd8951fa120467bf6d0e58b591d97ec0c2cb1bda1"}"#;
    let mut p = json!({"novarocks.doc.v2.slot.novarocks.mv~configuration":slot,"novarocks.doc.v2.mark.fixture~event~sample":marker});
    assert_eq!(
        wire::properties(&p).unwrap().slots["novarocks.mv~configuration"].writer,
        Some(7)
    );
    let mut corrupted = p.clone();
    corrupted["novarocks.doc.v2.mark.fixture~event~sample"] = json!(marker.replace("YWJj", "YWJk"));
    assert!(wire::properties(&corrupted).is_err());
    p["novarocks.doc.v2.slot.novarocks.mv~configuration"] =
        json!(slot.replace("\"writer\":7", "\"writer\":8"));
    assert!(wire::properties(&p).is_err());
}
#[test]
fn repartition_resolves_old_interpretation_in_current_pool() {
    let f = fixture();
    let replacement = &f["repartition"];
    let mut second = frame(0x22);
    second = second.replacen(
        f["binding"].as_str().unwrap(),
        replacement["binding"].as_str().unwrap(),
        1,
    );
    let mut r = response(vec![
        snapshot(1, None, "append", Some(frame(0x11))),
        snapshot(2, Some(1), "overwrite", Some(second)),
    ]);
    let props = &mut r["metadata"]["properties"];
    props[format!(
        "novarocks.doc.v2.rev.{}",
        replacement["interpretation"].as_str().unwrap()
    )] = replacement["interpretation_value"].clone();
    props[format!(
        "novarocks.doc.v2.rev.{}",
        replacement["binding"].as_str().unwrap()
    )] = replacement["binding_value"].clone();
    props["novarocks.doc.v2.root.novarocks.mv"] = replacement["binding"].clone();
    r["metadata"]["metadata-log"] = json!([{"metadata-file":"s3://unreadable/old-metadata.json"}]);
    let expectation =
        parse_expectation("ns.mv,publications=2,interpretation-changes=true").unwrap();
    assert!(verify_graph(&r, &expectation).is_ok());
    r["metadata"]["properties"]
        .as_object_mut()
        .unwrap()
        .remove(&format!(
            "novarocks.doc.v2.rev.{}",
            f["interpretation"].as_str().unwrap()
        ));
    assert!(verify_graph(&r, &expectation).is_err());
}
#[test]
fn slot_must_carry_other_owners_and_write_its_snapshot_id() {
    let mut r = response(vec![
        snapshot(1, None, "append", Some(frame(0x11))),
        snapshot(2, Some(1), "replace", Some(frame(0x11))),
    ]);
    r["metadata"]["snapshots"][0]["summary"]["novarocks.doc.v2.record.another~audit"] =
        json!("2.-.YQ");
    let e = parse_expectation("ns.mv,publications=1,slot-changes=1").unwrap();
    assert!(verify_graph(&r, &e).is_err());
    r["metadata"]["snapshots"][1]["summary"]["novarocks.doc.v2.record.another~audit"] =
        json!("2.-.YQ");
    assert!(verify_graph(&r, &e).is_ok());
    r["metadata"]["properties"]["novarocks.doc.v2.slot.novarocks.mv~configuration"] =
        fixture()["properties"]["novarocks.doc.v2.slot.novarocks.mv~configuration"].clone();
    assert!(verify_graph(&r, &e).is_err());
}
#[test]
fn native_publication_record_set_is_scoped_to_the_result_owner() {
    let mut summary = json!({"novarocks.doc.v2.record.another~audit": "2.-.YQ"});
    assert!(wire::records(&summary).is_ok());
    summary["novarocks.doc.v2.record.novarocks.mv~audit"] = json!("2.-.YQ");
    assert!(wire::records(&summary).is_err());
}

#[test]
fn zero_file_publication_is_append_and_metadata_only_cannot_add_dv() {
    let mut first = snapshot(1, None, "append", Some(frame(0x11)));
    first["summary"]["operation"] = json!("overwrite");
    assert!(
        verify_graph(
            &response(vec![first]),
            &parse_expectation("ns.mv,publications=1").unwrap()
        )
        .is_err()
    );
    let mut second = snapshot(2, Some(1), "append", Some(frame(0x22)));
    second["summary"]["added-delete-files"] = json!("1");
    assert!(
        verify_graph(
            &response(vec![snapshot(1, None, "append", Some(frame(0x11))), second]),
            &parse_expectation("ns.mv,publications=2,metadata-only-last=true").unwrap()
        )
        .is_err()
    );
}

fn proto_varint(out: &mut Vec<u8>, mut value: usize) {
    while value >= 128 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn proto_bytes(out: &mut Vec<u8>, field: usize, content: &[u8]) {
    proto_varint(out, (field << 3) | 2);
    proto_varint(out, content.len());
    out.extend_from_slice(content);
}

const STORAGE_UUID: &str = "33333333-3333-3333-3333-333333333333";

fn state_binding_body(layout_revision: &[u8], layout_digest: &[u8]) -> Vec<u8> {
    let mut layout = Vec::new();
    proto_bytes(&mut layout, 1, layout_revision);
    proto_bytes(&mut layout, 2, layout_digest);
    let mut state = Vec::new();
    proto_bytes(
        &mut state,
        1,
        b"__novarocks_mv_state_010203040506770809000a0b0c0d0e0f",
    );
    proto_bytes(&mut state, 2, &[0x22; 16]);
    proto_bytes(&mut state, 3, &[0x33; 16]);
    proto_bytes(&mut state, 4, &layout);
    let mut binding = bytes(B_HEX);
    binding[1] = 3;
    proto_bytes(&mut binding, 7, &state);
    binding
}

fn state_publication(snapshot: i64) -> Vec<u8> {
    let mut publication = vec![2];
    publication.extend_from_slice(&snapshot.to_be_bytes());
    publication.extend_from_slice(&bytes(P_HEX)[1..]);
    publication
}

#[test]
fn private_binding_and_publication_discriminate_the_exact_format_pair() {
    let raw = state_binding_body(&[0x44; 32], &[0x55; 32]);
    let binding = wire::binding(&raw).unwrap();
    assert_eq!(binding.format_version(), 3);
    assert_eq!(binding.publication_layout(), AggregateState);
    let state = binding.aggregate_state.unwrap();
    assert_eq!(state.storage_uuid, STORAGE_UUID);
    assert_eq!(state.layout.unwrap().layout_revision, "44".repeat(32));
    let publication = state_publication(701);
    let p = wire::publication(&publication, &binding.formats, AggregateState).unwrap();
    assert_eq!(p.state_snapshot, Some(701));
    assert_eq!(p.rows, Some(7));
    assert_eq!(
        p.watermarks,
        wire::publication(&bytes(P_HEX), &binding.formats, Ordinary)
            .unwrap()
            .watermarks
    );
    assert!(wire::publication(&publication, &binding.formats, Ordinary).is_err());
    assert!(wire::publication(&bytes(P_HEX), &binding.formats, AggregateState).is_err());
    for bad in [
        state_publication(0),
        state_publication(-1),
        publication[..8].to_vec(),
    ] {
        assert!(wire::publication(&bad, &binding.formats, AggregateState).is_err());
    }
    let mut unexpected_state = raw;
    unexpected_state[1] = 2;
    assert!(wire::binding(&unexpected_state).is_err());
    let mut missing_state = bytes(B_HEX);
    missing_state[1] = 3;
    assert!(wire::binding(&missing_state).is_err());
}

// Make a canonical, rehashed v2 envelope so graph failures are specifically
// about the document link and body, rather than an incidental hash mismatch.
fn insert_version(
    properties: &mut Value,
    owner: &str,
    name: &str,
    version: u32,
    refs: &BTreeMap<&str, &str>,
    content: &[u8],
) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(b"novarocks-document-identity/v2\0");
    for part in [owner, name, owner, name] {
        hash.update((part.len() as u32).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash.update(version.to_be_bytes());
    hash.update((refs.len() as u32).to_be_bytes());
    let mut frames = Vec::new();
    for (rel, id) in refs {
        hash.update((rel.len() as u32).to_be_bytes());
        hash.update(rel.as_bytes());
        hash.update(bytes(id));
        frames.push(format!(r#"{{"rel":"{rel}","id":"{id}"}}"#));
    }
    hash.update((content.len() as u64).to_be_bytes());
    hash.update(content);
    let id = wire::hex(&hash.finalize());
    let refs = frames.join(",");
    let content = wire::base64url(content);
    properties[format!("novarocks.doc.v2.rev.{id}")] = json!(format!(
        r#"{{"v":2,"owner":"{owner}","name":"{name}","format":{{"owner":"{owner}","name":"{name}","version":{version}}},"refs":[{refs}],"content":"{content}","id":"{id}"}}"#,
    ));
    id
}

#[test]
fn graph_links_private_binding_to_the_exact_layout_and_its_own_publication() {
    use sha2::{Digest, Sha256};
    let f = fixture();
    let definition = f["definition"].as_str().unwrap();
    let mapping = f["mapping"].as_str().unwrap();
    let mut r = response(vec![snapshot(1, None, "append", Some(frame(0x11)))]);
    r["metadata"]["table-uuid"] = json!(STORAGE_UUID);
    let props = &mut r["metadata"]["properties"];
    let mut l = vec![8, 3];
    proto_bytes(&mut l, 2, &bytes(definition));
    let mut target = Vec::new();
    proto_bytes(&mut target, 1, STORAGE_UUID.as_bytes());
    proto_bytes(&mut target, 2, b"schema");
    proto_bytes(&mut target, 3, b"spec");
    proto_bytes(
        &mut target,
        4,
        b"\x08\x01\x12\x01o\x1a\x01f\x22\x01t\x28\x00",
    );
    proto_bytes(&mut l, 9, &target);
    let l = insert_version(
        props,
        "novarocks.mv",
        "interpretation",
        3,
        &BTreeMap::from([("definition", definition)]),
        &l,
    );
    let layout_body = bytes("0801120e08011208cbf29ce4842223251801180220042a0408002006");
    let layout = insert_version(
        props,
        "novarocks.mv.aggregate-state",
        "layout",
        1,
        &BTreeMap::new(),
        &layout_body,
    );
    let refs = BTreeMap::from([
        ("definition", definition),
        ("interpretation", l.as_str()),
        ("mapping", mapping),
        ("aggregate-layout", layout.as_str()),
    ]);
    let binding = state_binding_body(&bytes(&layout), &Sha256::digest(&layout_body));
    let b = insert_version(props, "novarocks.mv", "binding", 3, &refs, &binding);
    let frame = |id: &str, raw: &[u8]| json!(format!("2.{id}.{}", wire::base64url(raw)));
    let p = state_publication(701);
    props["novarocks.doc.v2.root.novarocks.mv"] = json!(&b);
    r["metadata"]["snapshots"][0]["summary"][wire::PUBLICATION_KEY] = frame(&b, &p);
    let expected = parse_expectation("ns.mv,publications=1,logical-rows=7").unwrap();
    let summary = verify_graph(&r, &expected).unwrap();
    assert!(summary.contains("current private state=701"));

    let mut wrong_p = r.clone();
    wrong_p["metadata"]["snapshots"][0]["summary"][wire::PUBLICATION_KEY] =
        frame(&b, &bytes(P_HEX));
    assert!(
        verify_graph(&wrong_p, &expected)
            .unwrap_err()
            .to_string()
            .contains("publication layout")
    );
    let mut changed_owner = r.clone();
    changed_owner["metadata"]["table-uuid"] = json!("55555555-5555-5555-5555-555555555555");
    assert!(
        verify_graph(&changed_owner, &expected)
            .unwrap_err()
            .to_string()
            .contains("different REST storage object")
    );

    let mut wrong_digest = r.clone();
    let props = &mut wrong_digest["metadata"]["properties"];
    let wrong = state_binding_body(&bytes(&layout), &[1; 32]);
    let id = insert_version(props, "novarocks.mv", "binding", 3, &refs, &wrong);
    props["novarocks.doc.v2.root.novarocks.mv"] = json!(&id);
    assert!(
        verify_graph(&wrong_digest, &expected)
            .unwrap_err()
            .to_string()
            .contains("digest differs")
    );

    let mut wrong_link = r.clone();
    let props = &mut wrong_link["metadata"]["properties"];
    let mut wrong_refs = refs;
    wrong_refs.insert("aggregate-layout", mapping);
    let id = insert_version(props, "novarocks.mv", "binding", 3, &wrong_refs, &binding);
    props["novarocks.doc.v2.root.novarocks.mv"] = json!(&id);
    assert!(
        verify_graph(&wrong_link, &expected)
            .unwrap_err()
            .to_string()
            .contains("different layout revisions")
    );

    let mut wrong_format = r.clone();
    let props = &mut wrong_format["metadata"]["properties"];
    let fake_layout = insert_version(
        props,
        "novarocks.mv",
        "layout",
        1,
        &BTreeMap::new(),
        &layout_body,
    );
    wrong_refs.insert("aggregate-layout", &fake_layout);
    let wrong = state_binding_body(&bytes(&fake_layout), &Sha256::digest(&layout_body));
    let id = insert_version(props, "novarocks.mv", "binding", 3, &wrong_refs, &wrong);
    props["novarocks.doc.v2.root.novarocks.mv"] = json!(&id);
    assert!(
        verify_graph(&wrong_format, &expected)
            .unwrap_err()
            .to_string()
            .contains("different aggregate layout document identity")
    );
}

const B7_HEX: &str = concat!(
    "08071ad101080712086963655f726573741a07746573745f6e732206736f757263652a05696e707574320e6963",
    "65626572673a736f75726365380142240a07696365626572671215636f6e6e6563746f722d736e617073686f74",
    "2d6964180120094a0e696365626572673a736f757263655201615a06626967696e746204726561646a350a110a",
    "01611000180122087175616e746974791206626967696e741800221670726f76696465722d726561643a636f6c",
    "756d6e2d61720a6f6363757272656e63657a0a613d7175616e746974798201021801221108001205746f74616c",
    "1a06626967696e7432660a20505eb93ae3d3e7d417305adbe4619809245fd2212b9d30aa65d1349e1960f66012",
    "2065656565656565656565656565656565656565656565656565656565656565651a206f6f6f6f6f6f6f6f6f6f",
    "6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f42571210767676767676767676767676767676761a1072",
    "7272727272727272727272727272722206100118002803220a0a0408061000100228002a0208012a0712050807",
    "1201612a061a040a0201012a062204080010023000",
);

#[test]
fn manual_b7_preserves_ordered_uses_and_rejects_damaged_source_facts() {
    let raw = bytes(B7_HEX);
    let b = wire::binding(&raw).unwrap();
    let v = b.view.as_ref().unwrap();
    assert_eq!(b.format_version(), 7);
    assert!(!v.policy_applied);
    let mut marked = raw.clone();
    *marked.last_mut().unwrap() = 1;
    let protected = wire::binding(&marked).unwrap();
    assert!(protected.view.as_ref().unwrap().policy_applied);
    assert_eq!(protected.definition_revision, b.definition_revision);
    *marked.last_mut().unwrap() = 2;
    assert!(wire::binding(&marked).is_err());
    assert_eq!(v.view_uuid, Some([b'v'; 16]));
    assert_eq!(v.reset_operation_id, Some([b'r'; 16]));
    assert_eq!(v.uses.len(), 2);
    let source = b.view_sources().unwrap();
    assert!(source.contains("UnprovenAtPublicationEndpoint"));
    let visibility = [0x82, 0x01, 0x02, 0x18, 0x01];
    let offset = raw
        .windows(visibility.len())
        .position(|v| v == visibility)
        .unwrap();
    for invalid in [[0x08, 1], [0x10, 2], [0x18, 0], [0x18, 2]] {
        let mut damaged = raw.clone();
        damaged[offset + 3..offset + 5].copy_from_slice(&invalid);
        assert!(
            wire::binding(&damaged).is_err(),
            "accepted B7 visibility {invalid:?}"
        );
    }
    assert!(source.contains("Arguments([1, 1]), UnionAll([0, 2])"));
    assert!(source.contains("query_path: [(6, Some(0))], location: (2, None, None)"));
    for (field, index, error) in [
        ("12050807120161", 3, "another occurrence"),
        ("12050807120161", 6, "exact Connector field path"),
        ("1a040a020101", 4, "later or recursive edge"),
        (
            "70726f76696465722d726561643a636f6c756d6e2d61",
            4,
            "resolution digest",
        ),
    ] {
        let field = bytes(field);
        let mut damaged = raw.clone();
        let start = raw
            .windows(field.len())
            .position(|slice| slice == field)
            .unwrap();
        damaged[start + index] ^= if index == 4 && field.len() == 6 { 3 } else { 1 };
        assert!(
            wire::binding(&damaged)
                .err()
                .unwrap()
                .to_string()
                .contains(error),
            "damage to {field:?} must be attributed to {error}"
        );
    }
    let mut changed_uuid = raw.clone();
    let uuid_offset = raw
        .windows(16)
        .position(|slice| slice == [b'v'; 16])
        .unwrap();
    changed_uuid[uuid_offset] = b'z';
    assert_eq!(
        wire::binding(&changed_uuid).unwrap().definition_revision,
        b.definition_revision,
        "the private definition revision excludes the public V UUID"
    );
}

#[test]
fn view_definition_identifies_the_current_version_and_public_storage() {
    let mut response = json!({
        "metadata": {
            "view-uuid": "76767676-7676-7676-7676-767676767676",
            "current-version-id": 5,
            "schemas": [
                {"schema-id": 3, "type": "struct", "fields": [
                    {"id": 1, "name": "quantity", "required": true, "type": "long"},
                    {"id": 2, "name": "price", "required": false, "type":
                        {"type": "list", "element-id": 3, "element-required": false, "element": "decimal(9,2)"}}
                ]}
            ],
            "versions": [
                {"version-id": 2, "schema-id": 90},
                {"version-id": 5, "schema-id": 3, "default-catalog": "ice_rest",
                 "default-namespace": ["test_ns"], "representations": [
                    {"type": "sql", "dialect": "spark", "sql": "retained original syntax"},
                    {"type": "sql", "dialect": "trino", "sql": "SELECT quantity, price FROM example"}
                 ],
                 "storage-table": {"namespace": ["test_ns"],
                    "name": "__novarocks_mv_storage_010203040506770809000a0b0c0d0e0f"}}
            ]
        }
    });
    let v = view::read(&response).unwrap();
    assert_eq!(v.version, 5);
    assert_eq!(v.uuid, [b'v'; 16]);
    assert_eq!(v.storage_namespace, ["test_ns"]);
    assert_eq!(v.versions, BTreeSet::from([2, 5]));
    response["metadata"]["schemas"][0]["fields"][0]["doc"] = json!("new annotation");
    response["metadata"]["versions"][1]["representations"][0]["sql"] =
        json!("changed Spark syntax");
    response["metadata"]["versions"][1]["summary"] = json!({"novarocks.operation-id": "write"});
    assert_eq!(view::read(&response).unwrap().version, 5);
    response["metadata"]["versions"][1]["storage-table"]["catalog"] = Value::Null;
    assert!(view::read(&response).is_ok());
    response["metadata"]["versions"][1]["storage-table"]["catalog"] = json!("other");
    assert!(view::read(&response).is_err());
}

#[test]
fn retained_publications_use_their_own_b7_and_l5_after_view_replacement() {
    let mut lake = response(vec![
        snapshot(1, None, "append", None),
        snapshot(2, Some(1), "append", None),
    ]);
    let mut original = fixture();
    let mut properties = original["properties"].take();
    properties
        .as_object_mut()
        .unwrap()
        .retain(|k, _| !k.starts_with("novarocks.doc.v2.rev."));
    let mut column = vec![8, 0];
    for (tag, fact) in [
        (2, b"target".as_slice()),
        (3, b"bigint"),
        (4, b"storage"),
        (5, b"encode"),
        (6, b"decode"),
        (7, b"content"),
    ] {
        proto_bytes(&mut column, tag, fact);
    }
    column.extend([64, 1, 72, 0]);
    proto_bytes(&mut column, 10, b"declaration");
    column.extend([88, 3]);
    let mut m = vec![8, 1];
    proto_bytes(&mut m, 2, &column);
    let mapping = insert_version(
        &mut properties,
        "novarocks.mv",
        "mapping",
        1,
        &BTreeMap::new(),
        &m,
    );
    let mut ids = Vec::new();
    let raw = bytes(B7_HEX);
    let generation_offset = raw
        .windows(16)
        .position(|slice| slice == [b'r'; 16])
        .unwrap();
    for generation in *b"cd" {
        let mut raw = raw.clone();
        raw[generation_offset..generation_offset + 16].fill(generation);
        let definition = wire::binding(&raw).unwrap().definition_revision.unwrap();
        let mut l = vec![8, 5];
        proto_bytes(&mut l, 2, &definition);
        let l = insert_version(
            &mut properties,
            "novarocks.mv",
            "interpretation",
            5,
            &BTreeMap::new(),
            &l,
        );
        ids.push(insert_version(
            &mut properties,
            "novarocks.mv",
            "binding",
            7,
            &BTreeMap::from([
                ("interpretation", l.as_str()),
                ("mapping", mapping.as_str()),
            ]),
            &raw,
        ));
    }
    properties["novarocks.doc.v2.root.novarocks.mv"] = json!(&ids[1]);
    lake["metadata"]["properties"] = properties;
    for (index, b) in ids.iter().enumerate() {
        let mut payload = vec![7];
        payload.extend([index as u8 + 1; 16]);
        payload.extend(7_u64.to_be_bytes());
        payload.extend([0x18, 0]);
        let summary = &mut lake["metadata"]["snapshots"][index]["summary"];
        summary[wire::PUBLICATION_KEY] = json!(format!("2.{b}.{}", wire::base64url(&payload)));
        summary[REFRESH_STATE] = json!(
            json!({
                "view-version-id": index + 4, "refresh-start-timestamp-ms": 42,
                "source-states": []
            })
            .to_string()
        );
    }
    let config = super::wire::properties(&lake["metadata"]["properties"]).unwrap();
    let old_configuration = &config.slots["novarocks.mv~configuration"];
    let envelope = wire::configuration_v3_fixture(old_configuration).unwrap();
    lake["metadata"]["properties"]["novarocks.doc.v2.slot.novarocks.mv~configuration"] =
        json!(envelope);
    let expectation = parse_expectation(
        "ns.mv,publications=2,view=true,interpretation-changes=true,binding-changes=1",
    )
    .unwrap();
    let mut v = view::View {
        uuid: [b'v'; 16],
        version: 5,
        versions: BTreeSet::from([4, 5]),
        storage_namespace: vec!["ns"],
        storage_table: "__novarocks_mv_storage_example",
    };
    assert!(verify_graph_bound_to_view(&lake, &expectation, Some(&v)).is_ok());
    v.versions.remove(&4);
    assert!(
        verify_graph_bound_to_view(&lake, &expectation, Some(&v))
            .unwrap_err()
            .to_string()
            .contains("unobserved V version")
    );
}

#[test]
fn independent_reader_decodes_the_b7_source_tree_vector() {
    // The resolution digest covers uses and nodes, independent of policy provenance.
    let raw = bytes(
        &include_str!("binding-v7-source-tree.hex")
            .lines()
            .collect::<String>(),
    );
    assert_eq!(raw.len(), 1351);
    assert_eq!(
        crate::results_record::digest(&raw),
        "55583424faece0e1dbb69b6ca896d99d160b7628fe849346105be60b843c68f6"
    );
    let b = wire::binding(&raw).unwrap();
    let view = b.view.as_ref().unwrap();
    assert_eq!(view.view_uuid, Some([9; 16]));
    assert_eq!(view.reset_operation_id, Some([11; 16]));
    assert_eq!(b.occurrences.len(), 2);
    assert_ne!(b.occurrences[0].object, b.occurrences[1].object);
    let sources = b.view_sources().unwrap();
    assert!(sources.contains("Arguments([0, 1, 0])"));
    assert!(sources.contains("UnionAll([0, 1])"));
}

#[test]
fn b7_empty_and_unknown_inputs_with_suspended_state() {
    use sha2::{Digest, Sha256};
    let mut previous = None;
    for unknown in [vec![], vec![0x3a, 4, 8, 0, 16, 3]] {
        let mut hash = Sha256::new();
        let label = b"novarocks.mv.binding-resolution";
        hash.update((label.len() as u64).to_be_bytes());
        hash.update(label);
        hash.update(2u32.to_be_bytes());
        hash.update(0u64.to_be_bytes());
        hash.update((unknown.len() as u64).to_be_bytes());
        hash.update(&unknown);

        let mut raw = vec![8, 7];
        proto_bytes(&mut raw, 4, &[8, 0, 18, 1, b'x', 26, 1, b't']);
        let mut digests = Vec::new();
        proto_bytes(&mut digests, 1, &hash.finalize());
        proto_bytes(&mut digests, 2, &[0x22; 32]);
        proto_bytes(&mut digests, 3, &[0x33; 32]);
        proto_bytes(&mut raw, 6, &digests);
        let mut state = Vec::new();
        proto_bytes(
            &mut state,
            1,
            b"__novarocks_mv_state_010203040506770809000a0b0c0d0e0f",
        );
        proto_bytes(&mut state, 2, &[0x22; 16]);
        proto_bytes(&mut state, 3, &[0x33; 16]);
        proto_bytes(&mut raw, 7, &state);
        let mut view = vec![0x30, 0];
        view.extend_from_slice(&unknown);
        proto_bytes(&mut raw, 8, &view);
        let b = wire::binding(&raw).unwrap();
        assert!(b.occurrences.is_empty());
        assert_eq!(
            b.view.as_ref().unwrap().unknown_sources.is_empty(),
            unknown.is_empty()
        );
        assert_ne!(b.definition_revision, previous);
        previous = b.definition_revision;
        assert_eq!(
            b.aggregate_state.as_ref().unwrap().storage_uuid,
            STORAGE_UUID
        );
        assert_eq!(b.publication_layout(), Ordinary);
        let mut p = bytes("071111111111111111111111111111111100000000000000011800");
        assert_eq!(b.publication(&p).unwrap().rows, Some(1));
        p[0] = 8;
        assert!(b.publication(&p).is_err());
    }
}

/// Repeat the independently authored B7 vector with distinct occurrence IDs.
/// Keep the source tree referencing occurrence 7 and recompute its resolution digest.
#[test]
fn view_binding_occurrence_count_is_independent_of_historical_publications() {
    use sha2::{Digest, Sha256};
    fn bytes_fact(hash: &mut Sha256, bytes: &[u8]) {
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
    let raw = bytes(B7_HEX);
    let occurrence = &raw[5..214];
    assert_eq!(&occurrence[..2], &[8, 7]);
    let source_wire = &raw[raw.len() - 87 + 36..raw.len() - 2];
    for count in [0usize, 65_535, 65_536] {
        let mut hash = Sha256::new();
        bytes_fact(&mut hash, b"novarocks.mv.binding-resolution");
        hash.update(2u32.to_be_bytes());
        hash.update((count as u64).to_be_bytes());
        let mut data = vec![8, 7];
        for id in 1..=count {
            let mut entry = vec![8];
            proto_varint(&mut entry, id);
            entry.extend_from_slice(&occurrence[2..]);
            proto_bytes(&mut data, 3, &entry);
            for fact in [b"occurrence".as_slice(), b"iceberg:source", b"a", b"bigint"] {
                bytes_fact(&mut hash, fact);
            }
            hash.update(1u64.to_be_bytes());
            hash.update([1]);
            bytes_fact(&mut hash, b"provider-read:column-a");
        }
        bytes_fact(&mut hash, source_wire);
        let mut tail = raw[214..].to_vec();
        assert_eq!(&tail[19..23], &[50, 102, 10, 32]);
        tail[23..55].copy_from_slice(&hash.finalize());
        data.extend_from_slice(&tail);
        if count == 0 {
            assert!(wire::binding(&data).is_err());
            continue;
        }
        assert_eq!(wire::binding(&data).unwrap().occurrences.len(), count);
        data[6] = 2;
        assert!(wire::binding(&data).is_err());
    }
}
