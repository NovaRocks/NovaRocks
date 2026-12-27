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

use novarocks_observation_markers::{
    CONNECTOR_SCAN_FIRST_CHUNK,
    MarkerActivation::Observation,
    NODE_EXECUTION_ABANDONED, NODE_EXECUTION_RELEASE_APPLIED, NODE_EXECUTION_TERMINATION_COMPLETED,
    ObservationAction::{NodeExecutionLifecycle, ReaderMarker, TaskProtocol},
    TASK_TERMINAL_RETAINED, lookup, markers,
};
use std::collections::HashSet;

#[test]
fn registered_markers_have_unique_names_and_fields() {
    let mut names = HashSet::new();
    for marker in markers() {
        assert!(marker.name.starts_with("NOVAROCKS_"));
        assert!(
            names.insert(marker.name),
            "duplicate marker {}",
            marker.name
        );
        assert_eq!(lookup(marker.name), Some(marker));
        let mut fields = HashSet::new();
        for key in marker.keys {
            assert!(!key.is_empty());
            assert!(
                fields.insert(key),
                "duplicate field {} in {}",
                key,
                marker.name
            );
        }
    }
    assert!(lookup("NOVAROCKS_UNKNOWN_MARKER").is_none());
}

#[test]
fn first_scan_chunk_keeps_the_split_observation_fields() {
    let marker = lookup(CONNECTOR_SCAN_FIRST_CHUNK).unwrap();
    assert_eq!(marker.activation, Observation(ReaderMarker));
    assert_eq!(
        marker.keys,
        [
            "connector_name",
            "plan_node",
            "scheduled_split_sequence_id",
            "rows"
        ]
    );
}

#[test]
fn node_execution_lifecycle_records_use_their_own_action_and_epoch() {
    for name in [
        NODE_EXECUTION_ABANDONED,
        NODE_EXECUTION_TERMINATION_COMPLETED,
    ] {
        let marker = lookup(name).unwrap();
        assert_eq!(marker.activation, Observation(NodeExecutionLifecycle));
        assert!(marker.keys.contains(&"close_epoch"));
    }
    let completed = lookup(NODE_EXECUTION_TERMINATION_COMPLETED).unwrap();
    assert!(completed.keys.contains(&"cause"));
    assert!(!completed.keys.contains(&"retained_tasks"));
}

#[test]
fn release_and_terminal_events_require_task_observation() {
    for name in [NODE_EXECUTION_RELEASE_APPLIED, TASK_TERMINAL_RETAINED] {
        assert_eq!(lookup(name).unwrap().activation, Observation(TaskProtocol));
    }
}
