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

use super::{PolicySource, ReadSelection, captured_policy_version};
#[test]
fn published_policy_inputs_reuse_only_the_same_selection() {
    use novarocks_connector_api::connector::ConnectorMvSourceName;
    let table = |id, main: bool, uuid| PolicySource::Table {
        source: ConnectorMvSourceName {
            catalog: "ice".into(),
            namespace: vec!["security".into()],
            name: "regions".into(),
            uuid: uuid::Uuid::from_bytes([uuid; 16]),
        },
        snapshot_id: Some(id),
        selection: if main {
            ReadSelection::Current
        } else {
            ReadSelection::Snapshot(id)
        },
    };
    let previous = table(9, true, 1);
    assert_eq!(
        captured_policy_version(&previous, &[table(9, true, 1)]),
        Some(true)
    );
    assert_eq!(
        captured_policy_version(&previous, &[table(10, true, 1)]),
        Some(false)
    );
    assert_eq!(
        captured_policy_version(&previous, &[table(9, true, 2)]),
        Some(false)
    );
    assert_eq!(
        captured_policy_version(&previous, &[table(9, false, 1)]),
        None
    );
    assert_eq!(
        captured_policy_version(&table(9, false, 1), &[table(10, false, 1)]),
        None
    );
    let fixed = table(9, false, 1);
    assert_eq!(
        captured_policy_version(&fixed, std::slice::from_ref(&fixed)),
        None
    );
    assert_eq!(
        captured_policy_version(&fixed, &[table(9, true, 1)]),
        Some(true)
    );
    assert_eq!(
        captured_policy_version(&fixed, &[table(10, true, 1)]),
        Some(false)
    );
    assert_eq!(captured_policy_version(&previous, &[]), None);
}

#[test]
fn matching_ids_cannot_reuse_another_policy_timestamp_or_reference_kind() {
    let table = |selection| PolicySource::Table {
        source: novarocks_connector_api::connector::ConnectorMvSourceName {
            catalog: "ice".into(),
            namespace: vec!["sales".into()],
            name: "orders".into(),
            uuid: uuid::Uuid::from_bytes([1; 16]),
        },
        snapshot_id: Some(101),
        selection,
    };
    let previous = table(ReadSelection::TimestampMillis(10));
    let other = [
        table(ReadSelection::Current),
        table(ReadSelection::TimestampMillis(20)),
        table(ReadSelection::Snapshot(101)),
    ];
    assert_eq!(captured_policy_version(&previous, &other), None);
    assert_eq!(
        captured_policy_version(&previous, &[table(ReadSelection::TimestampMillis(10))]),
        Some(true)
    );
    assert_eq!(
        captured_policy_version(
            &table(ReadSelection::Branch("dev".into())),
            &[table(ReadSelection::Tag("dev".into()))]
        ),
        None
    );
}
