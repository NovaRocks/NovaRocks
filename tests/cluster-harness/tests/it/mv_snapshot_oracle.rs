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

use novarocks_cluster_harness::mv_snapshot_oracle::*;

use serde_json::{Value, json};

#[test]
fn compact_policy_sources_are_separate_from_the_standard_watermarks() {
    let mut payload = vec![9];
    payload.extend([0x11; 16]);
    payload.extend(7_u64.to_be_bytes());
    // The sole definition endpoint is 17. Policy reads c.n.t at 12 and c.n.v at 3.
    payload.extend(b"\x0a\x02\x08\x22\x12H\x0a%\x0a\x01c\x12\x01n\x1a\x01t\x22\x10");
    payload.extend([0xaa; 16]);
    payload.extend(b"*\x08\x1a\x02\x08\x01\x22\x02\x08\x18");
    payload.extend(b"\x0a\x1d\x0a\x01c\x12\x01n\x1a\x01v\x22\x10");
    payload.extend([0xbb; 16]);
    payload.extend([0x30, 6, 0x18, 1]);
    let p = compact_publication(&payload, false).unwrap();
    assert_eq!(p.policy_freshness, 1);
    assert_eq!(p.inputs, [Some(17)]);
    assert_eq!(p.rows, 7);
    assert!(matches!(
        &p.policy_sources[..],
        [
            PolicySource::Table {
                snapshot_id: Some(12),
                selection: Selection::Current,
                ..
            },
            PolicySource::View { version_id: 3, .. }
        ]
    ));
    payload.pop();
    assert!(compact_publication(&payload, false).is_err());
}

#[test]
fn preserves_current_and_fixed_source_selections_and_empty_snapshot() {
    let summary = json!({
        REFRESH_STATE: r#"{"view-uuid":"33333333-3333-3333-3333-333333333333","view-version-id":7,"refresh-start-timestamp-ms":42,"source-states":[{"type":"table","catalog":"first","namespace":["sales"],"name":"orders","uuid":"84cdf20d-5e9f-48f6-af99-120746355e57","ref":"main"},{"type":"table","catalog":"first","namespace":["sales"],"name":"orders","uuid":"84cdf20d-5e9f-48f6-af99-120746355e57","snapshot-id":21}]}"#
    });
    let status = RefreshState::from_summary(&summary).unwrap().unwrap();
    let uuid = "84cdf20d-5e9f-48f6-af99-120746355e57";
    assert_eq!(
        status.table_snapshot("first", uuid, Some("main")).unwrap(),
        None
    );
    assert_eq!(
        status.table_snapshot("first", uuid, None).unwrap(),
        Some(21)
    );
    assert!(status.table_snapshot("second", uuid, None).is_err());
    let mut raw = serde_json::to_value(status).unwrap();
    raw["source-states"][0]["snapshot-id"] = Value::Null;
    assert!(RefreshState::from_summary_text(&raw.to_string()).is_err());
    assert_eq!(Selection::decode(&[8, 1]).unwrap(), Selection::Current);
    assert_eq!(
        Selection::decode(&[16, 42]).unwrap(),
        Selection::Snapshot(21)
    );
    assert_eq!(
        Selection::decode(b"\x1a\x03dev").unwrap(),
        Selection::Branch("dev".into())
    );
    assert_eq!(
        Selection::decode(b"\x22\x03tag").unwrap(),
        Selection::Tag("tag".into())
    );
    assert_eq!(
        Selection::decode(&[40, 0]).unwrap(),
        Selection::TimestampMillis(0)
    );
    assert!(Selection::decode(&[8, 1, 16, 42]).is_err());
}

const RAW: &str = r#"{"view-uuid":"33333333-3333-3333-3333-333333333333","view-version-id":1,"refresh-start-timestamp-ms":99,"source-states":[{"type":"table","catalog":"c","namespace":["n"],"name":"t","uuid":"84cdf20d-5e9f-48f6-af99-120746355e57","snapshot-id":102},{"type":"table","catalog":"c","namespace":["n"],"name":"t","uuid":"84cdf20d-5e9f-48f6-af99-120746355e57","snapshot-id":101}]}"#;
const P: &str = "novarocks.doc.v2.record.novarocks.mv~publication";

// Hand-assembled projection of three timestamp selections on c.n.t, at
// 1, 2 and 3 ms. The two P frames have the very same public source set.
fn history(body: &str) -> Value {
    let id = "bc15e65f1510cc0da42ce8d1d6cba4209816d733beadb7e567b5101183f5779d";
    let binding = json!({"v":2,"owner":"novarocks.mv","name":"binding",
        "format":{"owner":"novarocks.mv","name":"binding","version":8},"refs":[],
        "content":"CAgajAEIARIBYxoBbiIBdDJUTlJNVkZDVDEAB2ljZWJlcmcAGWNvbm5lY3Rvci10YWJsZS1vYmplY3QtaWQAAQAkODRjZGYyMGQtNWU5Zi00OGY2LWFmOTktMTIwNzQ2MzU1ZTU3QiQKB2ljZWJlcmcSFWNvbm5lY3Rvci1zbmFwc2hvdC1pZBgBIAmKAQIoAhqMAQgCEgFjGgFuIgF0MlROUk1WRkNUMQAHaWNlYmVyZwAZY29ubmVjdG9yLXRhYmxlLW9iamVjdC1pZAABACQ4NGNkZjIwZC01ZTlmLTQ4ZjYtYWY5OS0xMjA3NDYzNTVlNTdCJAoHaWNlYmVyZxIVY29ubmVjdG9yLXNuYXBzaG90LWlkGAEgCYoBAigEGowBCAMSAWMaAW4iAXQyVE5STVZGQ1QxAAdpY2ViZXJnABljb25uZWN0b3ItdGFibGUtb2JqZWN0LWlkAAEAJDg0Y2RmMjBkLTVlOWYtNDhmNi1hZjk5LTEyMDc0NjM1NWU1N0IkCgdpY2ViZXJnEhVjb25uZWN0b3Itc25hcHNob3QtaWQYASAJigECKAZCEhIQMzMzMzMzMzMzMzMzMzMzMw","id":id});
    json!({
        "table-uuid":"22222222-2222-2222-2222-222222222222",
        "current-snapshot-id":12,
        "properties":{(format!("novarocks.doc.v2.rev.{id}")):binding.to_string()},
        "snapshots":[
            {"snapshot-id":10,"summary":{"operation":"overwrite",(P):format!("2.{id}.{body}"),(REFRESH_STATE):RAW}},
            {"snapshot-id":11,"parent-snapshot-id":10,"summary":{"operation":"replace",(P):false}},
            {"snapshot-id":12,"parent-snapshot-id":11,"summary":{"operation":"replace",(P):"bad",(REFRESH_STATE):"bad"}}
        ]
    })
}

#[test]
fn public_set_cannot_substitute_for_independent_input_positions() {
    let a = history("CVFRUVFRUVFRUVFRUVFRUVEAAAAAAAAAAwoDCMoBCgMIygEKAwjMARICGAA");
    let b = history("CVFRUVFRUVFRUVFRUVFRUVEAAAAAAAAAAwoDCMoBCgMIzAEKAwjMARICGAA");
    let mut sample = RefreshSample {
        scenario: "manual".into(),
        metadata: "metadata.json".into(),
        storage_uuid: "22222222-2222-2222-2222-222222222222".into(),
        scan_snapshot: 12,
        publication_snapshot: 10,
        raw: "raw.json".into(),
        sha256: "83205248f1e5ca770f6476c0800df1fc37e4310dab8014bb65f04a3fccff2ca3".into(),
        expected: RefreshState::from_summary_text(RAW).unwrap(),
        inputs: vec![Some(101), Some(101), Some(102)],
    };
    sample.expected.source_states.reverse();
    verify_sample(&a, &sample, RAW).unwrap();
    assert!(
        verify_sample(&b, &sample, RAW)
            .unwrap_err()
            .to_string()
            .contains("ordered input")
    );
    sample.inputs[1] = Some(102);
    verify_sample(&b, &sample, RAW).unwrap();
    assert!(
        verify_sample(&a, &sample, RAW)
            .unwrap_err()
            .to_string()
            .contains("ordered input")
    );
}

#[test]
fn first_data_snapshot_stops_lookup_even_when_empty_or_invalid() {
    let old = json!({"summary":{"operation":"append",(P):"P",(REFRESH_STATE):RAW}});
    for summary in [
        json!({"operation":"delete"}),
        json!({"operation":"delete",(P):"P"}),
    ] {
        let latest = json!({"parent-snapshot-id":1,"summary":summary});
        let snapshots = std::collections::BTreeMap::from([(1, &old), (2, &latest)]);
        let found = publication_carrier(&snapshots, Some(2));
        if summary.get(P).is_some() {
            assert!(found.is_err());
        } else {
            assert!(found.unwrap().is_none());
        }
    }
}

#[test]
fn namespace_segments_are_not_dotted_sql_schema_names() {
    // One fixed selection at snapshot 101, with the SQL schema named "a.b".
    let mut p = vec![9];
    p.extend([0x51; 16]);
    p.extend(3_u64.to_be_bytes());
    p.extend(b"\x0a\x03\x08\xca\x01\x12\x02\x18\x00");
    let mut state = RefreshState::from_summary_text(RAW).unwrap();
    state.source_states = vec![SourceState::Table {
        catalog: "c".into(),
        namespace: vec!["a".into(), "b".into()],
        name: "t".into(),
        uuid: "84cdf20d-5e9f-48f6-af99-120746355e57".into(),
        snapshot_id: Some(101),
        reference: None,
    }];
    let mut table = b"\x08\x01\x12\x01c\x1a\x01a\x1a\x01b\x22\x01t".to_vec();
    table.extend(b"\x32\x54NRMVFCT1\0\x07iceberg\0\x19connector-table-object-id\0\x01\0\x2484cdf20d-5e9f-48f6-af99-120746355e57");
    table.extend(b"\x42\x24\x0a\x07iceberg\x12\x15connector-snapshot-id\x18\x01\x20\x09");
    table.extend(b"\x8a\x01\x03\x10\xca\x01\x9a\x01\x03a.b");
    let mut binding = vec![8, 8, 26];
    prost::encoding::encode_varint(table.len() as u64, &mut binding);
    binding.extend(table);
    binding.extend(b"\x42\x12\x12\x10");
    binding.extend([0x33; 16]);
    verify_binding(&binding, &p, &state).unwrap();
    let SourceState::Table { namespace, .. } = &mut state.source_states[0] else {
        unreachable!()
    };
    *namespace = vec!["a.b".into()];
    assert!(verify_binding(&binding, &p, &state).is_err());
}
