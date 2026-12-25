// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

// Pure predicates and typed submitted-request checks, not Acceptance.
use super::super::result_delivery_inputs::RetentionShape;
use super::*;
use sha2::{Digest, Sha256};
#[test]
fn original_harness_role_tuple_serializes_four_flat_exact_identities() {
    let roles: [_; 4] = std::array::from_fn(|index| ProcessLaunchIdentity {
        role: ["coordinator", "worker-0", "worker-1", "worker-2"][index].into(),
        pid: 100 + index as u32,
        ready: None,
        process_start_token: format!("macos:1791559530:{}", 100 + index),
    });
    let actual = original_role_inventory((&roles[0], &roles[1..])).unwrap();
    let flat = actual.as_array().unwrap();
    assert_eq!(flat.len(), 4);
    for (row, original) in flat.iter().zip(&roles) {
        assert_eq!(row, &serde_json::to_value(original).unwrap());
    }
    // The historical tuple wire shape has two positions and must never be
    // emitted as a substitute for the independently observed four roles.
    assert_ne!(
        actual,
        serde_json::to_value((&roles[0], &roles[1..])).unwrap()
    );
    assert!(original_role_inventory((&roles[0], &roles[1..3])).is_err());
    assert!(original_role_inventory((&roles[1], &roles[1..])).is_err());
    let mut reordered = roles[1..].to_vec();
    reordered.swap(0, 1);
    assert!(original_role_inventory((&roles[0], &reordered)).is_err());
}
fn roots(sealed: bool, holder: bool) -> [BTreeMap<String, u64>; 3] {
    let mut roots: [_; 3] = std::array::from_fn(|_| {
        ROOT_FIELDS
            .iter()
            .map(|name| (name.to_string(), 0))
            .collect::<BTreeMap<_, _>>()
    });
    let row = &mut roots[1];
    if !sealed {
        for (name, value) in [
            ("channels", 1),
            ("terminal_task_records", 1),
            ("ends_published", 1),
            ("data_positions", 2),
            ("payload_bytes", S + 8),
            ("segments", 2),
            ("watermark_bytes", 32 << 20),
            ("queued_bytes", S + 65536),
        ] {
            row.insert(name.into(), value);
        }
    }
    row.insert("deliveries".into(), u64::from(holder));
    roots
}
#[test]
fn open_and_sealed_roots_with_and_without_a_held_response_have_distinct_facts() {
    for sealed in [false, true] {
        for holder in [false, true] {
            for expected_sealed in [false, true] {
                for expected_holder in [false, true] {
                    assert_eq!(
                        roots_match(&roots(sealed, holder), 1, expected_sealed, expected_holder)
                            .unwrap(),
                        (sealed, holder) == (expected_sealed, expected_holder)
                    );
                }
            }
        }
    }
}
#[test]
fn an_open_root_requires_both_segments_and_an_unacknowledged_end() {
    for (field, invalid) in [
        ("channels", 0),
        ("terminal_task_records", 0),
        ("ends_published", 0),
        ("ends_acknowledged", 1),
        ("sealed", 1),
        ("queued_bytes", S),
        ("data_positions", 1),
        ("payload_bytes", S),
        ("segments", 1),
        ("segments", 3),
        ("watermark_bytes", 0),
        ("output_blocked", 1),
        ("pool_blocked", 1),
    ] {
        for holder in [false, true] {
            let mut rows = roots(false, holder);
            rows[1].insert(field.into(), invalid);
            assert!(
                !roots_match(&rows, 1, false, holder).unwrap(),
                "{field}={invalid}"
            );
        }
    }
}
#[test]
fn a_sealed_root_keeps_nothing_but_the_held_response() {
    for field in ROOT_FIELDS.iter().filter(|field| **field != "deliveries") {
        for holder in [false, true] {
            let mut rows = roots(true, holder);
            rows[1].insert((*field).into(), 1);
            assert!(!roots_match(&rows, 1, true, holder).unwrap(), "{field}");
        }
    }
}
#[test]
fn foreign_root_wrong_backend_missing_or_extra_projection_field_refuse() {
    assert!(!roots_match(&roots(true, true), 0, true, true).unwrap());
    assert!(roots_match(&roots(true, true), 3, true, true).is_err());
    let mut rows = roots(true, true);
    rows[0].insert("channels".into(), 1);
    assert!(!roots_match(&rows, 1, true, true).unwrap());
    let mut rows = roots(true, true);
    rows[1].remove("queued_bytes");
    assert!(roots_match(&rows, 1, true, true).is_err());
    let mut rows = roots(true, true);
    rows[1].insert("unfrozen".into(), 1);
    assert!(roots_match(&rows, 1, true, true).is_err());
}
fn root() -> TaskIdentity {
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(-7, 23), AttemptId::new(2).unwrap()).unwrap(),
        StageId::new(9).unwrap(),
        TaskId::new(17).unwrap(),
        "019a0203-0405-7000-8000-000000000001"
            .parse::<WorkerProcessId>()
            .unwrap(),
    )
}
#[test]
fn actual_request_encodes_full_identity_nonzero_wait_and_proven_ack_only_frontier() {
    let original = root();
    for ack in [false, true] {
        let read = request(original, ack).unwrap();
        let mut wire = encode_read(&read);
        assert_eq!(
            decode_read(&wire, FieldPath::root("component_actual_request")).unwrap(),
            read
        );
        assert_eq!(read.root_task(), original);
        assert_eq!(
            read.wanted().map(NonZeroU64::get),
            if ack { None } else { Some(1) }
        );
        assert_eq!(read.consumed(), u64::from(ack));
        wire.max_wait_millis = 0;
        assert!(decode_read(&wire, FieldPath::root("component_zero_wait")).is_err());
    }
}
#[test]
fn independent_trino_data1_literal_and_original_clocks_remain_fixed() {
    let [first, tail] = RetentionShape::Normal.independent_segments().unwrap();
    assert_eq!(first.len(), S as usize);
    assert_eq!(tail, [b'x', b'x', b'x', b'x', b'x', b'x', b'"', b']']);
    assert_eq!(
        format!("{:x}", Sha256::digest(first)),
        "708e2b855b167d324638a01359fd1be6106151a152ce41ad56dcb15811e93b0c"
    );
    assert_eq!(
        (WHOLE.as_millis(), PROTOCOL.as_millis(), SAMPLES),
        (20000, 5000, 51)
    );
}
#[test]
fn cancellation_requires_the_actual_typed_trino_error() {
    let error = |code, name, kind| {
        serde_json::from_str::<TrinoError>(&json!({"message":"actual test error","errorCode":code,"errorName":name,"errorType":kind}).to_string()).unwrap()
    };
    validate_public_terminal(&error(3, "USER_CANCELED", "USER_ERROR")).unwrap();
    for (code, name, kind) in [
        (0, "GENERIC_USER_ERROR", "USER_ERROR"),
        (65536, "GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR"),
        (3, "USER_CANCELED", "INTERNAL_ERROR"),
    ] {
        assert!(validate_public_terminal(&error(code, name, kind)).is_err());
    }
}

#[test]
fn failure_evidence_reads_owned_context_without_invoking_an_unknown_error_formatter() {
    #[derive(Debug)]
    struct NeverFormat;
    impl std::fmt::Display for NeverFormat {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            panic!("raw source Display must not be invoked");
        }
    }
    impl std::error::Error for NeverFormat {}
    let original = anyhow::Error::new(NeverFormat);
    assert_eq!(error_fact(&original)["class"], "OtherActualSourceRetained");
    let missing = None::<()>
        .context("required original observer field missing")
        .unwrap_err();
    let fact = error_fact(&missing);
    assert_eq!(fact["class"], "StaticContext");
    assert_eq!(fact["context"], "required original observer field missing");
}
