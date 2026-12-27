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
use evidence::{Destination, Trace};
use novarocks_observation_markers::{
    EXCHANGE_SNAPSHOT, EXCHANGE_SOURCE_HANDOFF, TASK_SPLIT_ASSIGNMENT_ACCEPTED as ACCEPTED,
    TASK_SPLIT_QUEUE_DEQUEUE as DEQUEUE, TASK_SPLIT_WINDOW_SEND as SEND,
    TASK_SPLIT_WINDOW_WIRE as WIRE,
};

#[test]
fn object_labels_accept_encoded_gather_partitions_only_in_the_data_directory() {
    for value in [1, 2, 3] {
        let location = format!("s3://bucket/run=7/data/p={value}/file.parquet");
        let paths = object_label_paths(&location).unwrap();
        assert_eq!(
            paths,
            ["=", "%3D", "%3d"].map(|separator| {
                format!("/bucket/run=7/data/p{separator}{value}/file.parquet")
            })
        );
    }
    for key in [
        "p=1/metadata/m.avro",
        "data/k=1/file.parquet",
        "data/p=text/file.parquet",
        "data/p=1.parquet",
    ] {
        let location = format!("s3://bucket/{key}");
        assert_eq!(
            object_label_paths(&location).unwrap(),
            [format!("/bucket/{key}")]
        );
    }
}

#[test]
fn page_tokens_count_replays_once_and_reject_changed_data() {
    let mut pages = Pages::default();
    assert!(pages.consume(0, &json!({})).unwrap());
    assert!(check_prefix(&pages.rows).is_err());
    let prefix = json!({"data":[[3],[1]]});
    assert!(pages.consume(1, &prefix).unwrap());
    assert!(!pages.consume(1, &prefix).unwrap());
    assert_eq!(pages.rows, [3, 1]);
    check_prefix(&pages.rows).unwrap();
    assert!(pages.consume(1, &json!({"data":[[1]]})).is_err());
    for wrong in [&[1, 1][..], &[2], &[4], &[1, 3, 5]] {
        assert!(check_prefix(wrong).is_err());
    }
}

#[test]
fn only_successful_get_bodies_with_bytes_count() {
    let mut event = DelayedS3Event {
        kind: DelayedS3EventKind::BodyComplete,
        status: Some(206),
        request_id: 1,
        connection_id: 2,
        elapsed_millis: 0,
        protocol: "http".into(),
        method: Method::GET,
        object_id: Some("M2".into()),
        read_class: None,
        range: Some("bytes=1-3".into()),
        bytes: 3,
    };
    let valid = |e: &DelayedS3Event| complete(std::slice::from_ref(e), "M2");
    assert!(valid(&event));
    assert!(!complete(std::slice::from_ref(&event), "M1"));
    event.status = Some(404);
    assert!(!valid(&event));
    event.status = Some(200);
    event.bytes = 0;
    assert!(!valid(&event));
    event.bytes = 3;
    event.method = Method::HEAD;
    assert!(!valid(&event));
    event.method = Method::GET;
    event.kind = DelayedS3EventKind::UpstreamStarted;
    assert!(!valid(&event));
}

fn initial() -> Trace {
    let mut frontend = Vec::new();
    let mut wire = Vec::new();
    let mut backends = BTreeMap::new();
    for (task, worker) in [(1, "local"), (2, "remote")] {
        let key = format!(
            "execution_id=-1:9:2 backend={worker} stage=4 task={task} attempt=2 plan_node=5"
        );
        frontend.push(format!("{SEND} {key} first=1 last=1 selected=1 remaining=1 queued_items=0 used_items=0 used_weight=0 suffix=0 closed=false sealed=false"));
        wire.push(format!(
            "{WIRE} {key} operation=op{task} first=1 last=1 sealed=false"
        ));
        backends.insert(worker.to_string(),vec![
            format!("{ACCEPTED} execution_id=-1:9:2 task_key=sender{task} plan_node=5 enqueued=1 duplicate=0 accepted_through=1 operation=op{task} logical_seal=false"),
            format!("{DEQUEUE} {key} task_key=sender{task} dequeued=Some(1) closed=false sealed=false"),
        ]);
    }
    frontend.extend(wire);
    backends.get_mut("local").unwrap().push(format!("{EXCHANGE_SNAPSHOT} event={EXCHANGE_SOURCE_HANDOFF} execution_id=-1:9:2 edge=8 source_fragment=3 source=remote source_stage=4 source_task=2 destination=local destination_stage=7 destination_task=1 node_id=9 task_key=receiver rows=1"));
    Trace {
        execution: "-1:9:2".into(),
        root: Destination {
            process: "local".into(),
            stage: 7,
            task: 1,
        },
        frontend,
        backends,
    }
}

#[test]
fn remote_delivery_requires_fresh_operation_and_matching_sender() {
    initial().delivery(true).unwrap();
    for (backend, index, old, new) in [
        (
            "remote",
            0,
            "enqueued=1 duplicate=0",
            "enqueued=0 duplicate=1",
        ),
        ("remote", 0, "operation=op2", "operation=op1"),
        ("remote", 1, "dequeued=Some(1)", "dequeued=Some(2)"),
        ("remote", 1, "sealed=false", "sealed=true"),
        ("local", 2, "source=remote", "source=local"),
        ("local", 2, "source_task=2", "source_task=1"),
        ("local", 2, "destination_stage=7", "destination_stage=4"),
        ("local", 2, "rows=1", "rows=0"),
    ] {
        let mut trace = initial();
        let line = &mut trace.backends.get_mut(backend).unwrap()[index];
        *line = line.replace(old, new);
        assert!(trace.delivery(true).is_err(), "{old} became {new}");
    }
}

#[test]
fn workers_can_send_in_different_turns_but_each_decision_precedes_its_first_attempt() {
    let mut trace = initial();
    // The local task installs and sends before the remote task installs.
    trace.frontend.swap(1, 2);
    trace.delivery(true).unwrap();

    // A retry cannot rescue an out-of-order decision on the remote queue.
    trace.frontend.swap(2, 3);
    trace.frontend.push(trace.frontend[2].clone());
    assert!(trace.delivery(true).is_err());
}

#[test]
fn receiver_or_sibling_seals_cannot_prove_original_sender_exit() {
    let mut trace = initial();
    let seal = |key: &str| {
        format!(
            "{ACCEPTED} execution_id=-1:9:2 task_key={key} plan_node=5 enqueued=0 duplicate=0 accepted_through=1 operation=last logical_seal=true"
        )
    };
    let lines = trace.backends.get_mut("remote").unwrap();
    lines.push(seal("receiver"));
    lines.push(seal("sender1"));
    assert!(!evidence::sealed(lines, &lines[1]));
    lines.push(seal("sender2"));
    assert!(evidence::sealed(lines, &lines[1]));
    assert!(trace.delivery(true).is_err(), "seal preceded M2 release");
}
