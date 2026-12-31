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

use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorReadNamedReference, ConnectorReadReferenceFacts,
    ConnectorReadReferenceKind, ConnectorReadSnapshotLogEntry,
};
use std::sync::Arc;

#[test]
fn spi5b_reference_facts_are_canonicalized_deterministically() {
    let facts = ConnectorReadReferenceFacts::try_new(
        vec![30, 10, 20],
        vec![
            ConnectorReadSnapshotLogEntry {
                snapshot_id: 30,
                timestamp_millis: 200,
            },
            ConnectorReadSnapshotLogEntry {
                snapshot_id: 10,
                timestamp_millis: 100,
            },
        ],
        vec![
            ConnectorReadNamedReference {
                name: Arc::from("release"),
                kind: ConnectorReadReferenceKind::Tag,
                snapshot_id: 30,
            },
            ConnectorReadNamedReference {
                name: Arc::from("main"),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: 20,
            },
        ],
        Some(20),
    )
    .expect("facts are valid");

    assert_eq!(facts.snapshot_ids(), &[10, 20, 30]);
    assert_eq!(facts.snapshot_log()[0].snapshot_id, 30);
    assert_eq!(facts.named_references()[0].name.as_ref(), "main");
    assert_eq!(facts.current_snapshot_id(), Some(20));
}

#[test]
fn spi5b_reference_facts_reject_unknown_named_reference_snapshot() {
    let error = ConnectorReadReferenceFacts::try_new(
        vec![10],
        Vec::new(),
        vec![ConnectorReadNamedReference {
            name: Arc::from("main"),
            kind: ConnectorReadReferenceKind::Branch,
            snapshot_id: 20,
        }],
        None,
    )
    .expect_err("unknown named-reference snapshot is corrupt connector data");

    assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
}

#[test]
fn spi5b_reference_facts_sort_and_validate_references_against_snapshots() {
    let facts = ConnectorReadReferenceFacts::try_new(
        vec![7, 3],
        vec![
            ConnectorReadSnapshotLogEntry {
                snapshot_id: 7,
                timestamp_millis: 20,
            },
            ConnectorReadSnapshotLogEntry {
                snapshot_id: 3,
                timestamp_millis: 10,
            },
        ],
        vec![
            ConnectorReadNamedReference {
                name: Arc::from("main"),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: 7,
            },
            ConnectorReadNamedReference {
                name: Arc::from("release"),
                kind: ConnectorReadReferenceKind::Tag,
                snapshot_id: 3,
            },
        ],
        Some(7),
    )
    .expect("well-formed reference facts");

    assert_eq!(facts.snapshot_ids(), &[3, 7]);
    assert_eq!(
        facts
            .snapshot_log()
            .iter()
            .map(|entry| entry.snapshot_id)
            .collect::<Vec<_>>(),
        vec![7, 3]
    );
    assert_eq!(
        facts
            .named_references()
            .iter()
            .map(|reference| reference.name.as_ref())
            .collect::<Vec<_>>(),
        vec!["main", "release"]
    );
    assert_eq!(facts.current_snapshot_id(), Some(7));

    assert_eq!(
        ConnectorReadReferenceFacts::try_new(
            vec![3],
            vec![],
            vec![ConnectorReadNamedReference {
                name: Arc::from("missing"),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: 99,
            }],
            None,
        )
        .expect_err("references to an unknown snapshot must fail")
        .kind(),
        ConnectorErrorKind::CorruptData
    );
}

#[test]
fn large_reference_list_preserves_names_and_snapshot_ownership() {
    let name: Arc<str> = "branch".repeat(11 << 20).into();
    let facts = ConnectorReadReferenceFacts::try_new(
        vec![11, 7],
        vec![],
        vec![
            ConnectorReadNamedReference {
                name: "main".into(),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: 11,
            },
            ConnectorReadNamedReference {
                name: name.clone(),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: 7,
            },
        ],
        Some(11),
    )
    .unwrap();
    assert_eq!(facts.named_references()[0].name, name);
    assert_eq!(facts.named_references()[0].snapshot_id, 7);
    assert_eq!(facts.named_references()[1].name.as_ref(), "main");
    assert_eq!(facts.current_snapshot_id(), Some(11));
}

#[test]
fn switch_log_keeps_the_first_maximum_across_ties_clock_skew_and_rollbacks() {
    use novarocks_connector_types::snapshot_at_time;
    let log = [(500, 101), (500, 96), (499, 103), (501, 96), (502, 101)];
    for (time, expected) in [
        (498, None),
        (499, Some(103)),
        (500, Some(101)),
        (501, Some(96)),
        (502, Some(101)),
    ] {
        assert_eq!(snapshot_at_time(log, time), expected);
    }
}
