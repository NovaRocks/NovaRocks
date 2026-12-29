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

use super::*;
use serde_json::json;

const GOLDEN: &str = r#"{
  "view-uuid":"00000000-0000-0000-0000-0000000000ff",
  "view-version-id": 7,
  "refresh-start-timestamp-ms": 1796004000000,
  "source-states": [
    {"type":"table","catalog":"lake","namespace":["org","sales"],"name":"orders","uuid":"00000000-0000-0000-0000-000000000001","snapshot-id":102,"ref":"main"},
    {"type":"table","catalog":"lake","namespace":["org","sales"],"name":"orders","uuid":"00000000-0000-0000-0000-000000000001","snapshot-id":101},
    {"type":"table","catalog":"other","namespace":["sales"],"name":"empty","uuid":"00000000-0000-0000-0000-000000000002","ref":"main"},
    {"type":"view","catalog":"lake","namespace":["sales"],"name":"u","uuid":"00000000-0000-0000-0000-000000000003","version-id":3},
    {"type":"table","catalog":"lake","namespace":["sales"],"name":"u__storage","uuid":"00000000-0000-0000-0000-000000000004","snapshot-id":8701,"ref":"main"}
  ]
}"#;

#[test]
fn standard_refresh_state_preserves_source_names_and_reading_choices() {
    let state = decode(GOLDEN).unwrap();
    assert_eq!(state.view_version_id, 7);
    assert_eq!(state.refresh_start_timestamp_ms, 1_796_004_000_000);
    assert!(
        matches!(&state.source_states[0], ConnectorMvSourceState::Table {
        source,
        snapshot_id: Some(102),
        reference: Some(reference),
    } if source.namespace == ["org", "sales"] && reference == "main")
    );
    assert!(matches!(
        &state.source_states[1],
        ConnectorMvSourceState::Table {
            snapshot_id: Some(101),
            reference: None,
            ..
        }
    ));
    assert!(
        matches!(&state.source_states[2], ConnectorMvSourceState::Table {
        source,
        snapshot_id: None,
        ..
    } if source.catalog == "other")
    );
    assert!(matches!(
        &state.source_states[3],
        ConnectorMvSourceState::View { version_id: 3, .. }
    ));
    assert!(
        matches!(&state.source_states[4], ConnectorMvSourceState::Table {
        source,
        snapshot_id: Some(8701),
        reference: Some(reference),
    } if source.name == "u__storage" && reference == "main")
    );
    let emitted: Value = serde_json::from_str(&encode(&state).unwrap()).unwrap();
    let original: Value = serde_json::from_str(GOLDEN).unwrap();
    assert_eq!(emitted["view-uuid"], original["view-uuid"]);
    assert_eq!(emitted["view-version-id"], original["view-version-id"]);
    let mut actual = emitted["source-states"].as_array().unwrap().clone();
    let mut expected = original["source-states"].as_array().unwrap().clone();
    let sort = |items: &mut [Value]| items.sort_by_cached_key(Value::to_string);
    sort(&mut actual);
    sort(&mut expected);
    assert_eq!(actual, expected);
}

#[test]
fn bad_known_source_is_a_format_error_and_unknown_type_is_retained() {
    let mut record: Value = serde_json::from_str(GOLDEN).unwrap();
    record["source-states"][1]["snapshot-id"] = Value::Null;
    assert_eq!(
        decode(&record.to_string()).unwrap_err().kind(),
        ConnectorErrorKind::CorruptData
    );
    record["source-states"][1] = json!({"type":"future-source"});
    let state = decode(&record.to_string()).unwrap();
    assert!(
        matches!(&state.source_states[1], ConnectorMvSourceState::Unrecognized {
        source_type,
    } if source_type == "future-source")
    );
}

#[test]
fn version_carry_preserves_standard_payload_and_extensions() {
    let mut original: Value = serde_json::from_str(GOLDEN).unwrap();
    original["spec-extension"] = json!({"payload":[1, 2, 3]});
    original["source-states"][0]["source-extension"] = json!(true);
    let carried: Value =
        serde_json::from_str(&replace_version(&original.to_string(), 8).unwrap()).unwrap();
    original["view-version-id"] = json!(8);
    assert_eq!(carried, original);
}
