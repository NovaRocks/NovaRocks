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

mod file_selection;
pub(crate) mod fixtures;

pub(super) fn check_integer_window_identities(
    metadata: &super::TableMetadata,
    window: super::ConnectorReadChangeWindow,
) {
    use super::{ConnectorErrorKind, SchemaTableName, pinned_change_window_handle};
    use crate::scalar_integer_domain::ScalarIntegerDomain;
    use serde_json::json;

    let name = SchemaTableName::try_new("db", "tiny").unwrap();
    let evolved = |field_id, field_name| {
        let mut raw = serde_json::to_value(metadata).unwrap();
        let mut next = raw["schemas"][0].clone();
        next["schema-id"] = json!(1);
        next["fields"][0]["id"] = json!(field_id);
        next["fields"][0]["name"] = json!(field_name);
        raw["schemas"].as_array_mut().unwrap().push(next);
        raw["last-column-id"] = json!(field_id);
        raw["current-schema-id"] = json!(1);
        for snapshot in raw["snapshots"].as_array_mut().unwrap() {
            snapshot["schema-id"] = if snapshot["snapshot-id"] == json!(window.from_snapshot_id()) {
                json!(0)
            } else {
                json!(1)
            };
        }
        serde_json::from_value::<super::TableMetadata>(raw).unwrap()
    };
    let renamed = evolved(1, "renamed");
    let handle = pinned_change_window_handle(&name, &renamed, window)
        .unwrap()
        .unwrap();
    assert_eq!(
        handle.columns()[0].scalar_integer_domain(),
        Some(ScalarIntegerDomain::Int8)
    );
    assert_eq!(
        handle
            .parse_table_schema()
            .unwrap()
            .field_by_id(1)
            .unwrap()
            .name,
        "renamed"
    );
    let replaced = evolved(2, "tiny");
    let error = pinned_change_window_handle(&name, &replaced, window).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
}
