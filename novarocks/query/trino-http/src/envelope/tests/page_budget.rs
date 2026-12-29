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

use super::super::*;

#[test]
fn maximal_frozen_envelope_fits_reserve_without_geometric_growth_or_message_tree() {
    let message = "x".repeat(16 * 1024 - 2); // JSON value quotes are part of the wire bound.
    let error = TrinoQueryError {
        message,
        error_code: i32::MAX,
        error_name: "GENERIC_INSUFFICIENT_RESOURCES",
        error_type: "INSUFFICIENT_RESOURCES",
        error_location: Some(crate::error_mapping::TrinoErrorLocation {
            line_number: u32::MAX,
            column_number: u32::MAX,
        }),
        sql_state: None,
        failure_info: None,
    };
    let id = "99991231_235959_99999_zzzzz";
    let base = "http://localhost:65535";
    let uris = PageUris::new(base, id);
    let slug = uris.slug(u64::MAX);
    let mut value = envelope(
        id,
        &uris.info,
        Some((&uris, u64::MAX)),
        "FINISHED",
        Some(&error),
        Some("ALTER MATERIALIZED VIEW REFRESH"),
    );
    value.update_count = Some(u64::MAX);
    value.stats.apply_execution(&StatementExecutionSnapshot {
        scheduled: Some(false),
        nodes: Some(u64::MAX),
        counters: TaskExecutionCounters {
            total_drivers: Some(u64::MAX),
            queued_drivers: Some(u64::MAX),
            running_drivers: Some(u64::MAX),
            completed_drivers: Some(u64::MAX),
            processed_rows: Some(u64::MAX),
            physical_input_bytes: Some(u64::MAX - 1),
            internal_network_input_bytes: Some(1),
            physical_written_bytes: Some(u64::MAX),
            cpu_time_nanos: Some(u64::MAX),
            blocked_drivers: Some(u64::MAX),
            waiting_for_memory: Some(true),
        },
        memory: novarocks_query::query_control::StatementMemoryStatistics {
            peak_user_reservation_bytes: Some(u64::MAX),
            ..Default::default()
        },
        output_stage: None,
    });
    value.stats.elapsed_time_millis = u64::MAX;
    value.stats.queued_time_millis = u64::MAX;
    let expected = serde_json::to_vec(&value).unwrap();
    assert!(
        expected.len() - serde_json::to_vec(&error.message).unwrap().len()
            <= crate::paging::PAGE_ENVELOPE_METADATA_BYTES
    );
    assert!(expected.len() <= crate::paging::PAGE_ENVELOPE_RESERVE_BYTES);
    let scratch = BoundedJsonBytes::new(PAGE_ENVELOPE_RESERVE_BYTES).unwrap();
    let chunks = page_chunks(
        value,
        None,
        None,
        None,
        PageEnvelopeStorage::Terminal(scratch),
    );
    let actual = chunks
        .iter()
        .flat_map(|chunk| chunk.iter().copied())
        .collect::<Vec<_>>();
    let mut expected: serde_json::Value = serde_json::from_slice(&expected).unwrap();
    expected["infoUri"] = format!("{base}/v1/query/{id}").into();
    expected["nextUri"] = format!("{base}/v1/statement/executing/{id}/{slug}/{}", u64::MAX).into();
    let decoded: serde_json::Value = serde_json::from_slice(&actual).unwrap();
    assert_eq!(decoded, expected);
    assert!(actual.len() as u64 <= uris.continuing_bytes);
    assert_eq!(decoded["stats"]["peakMemoryBytes"], u64::MAX);
    assert!(decoded["stats"].get("cpuTimeMillis").is_none());
    assert!(decoded.get("partialCancelUri").is_none());
}
#[test]
fn unknown_envelope_growth_is_refused_before_payload_allocation() {
    let source = "x".repeat(crate::paging::PAGE_ENVELOPE_RESERVE_BYTES);
    assert!(
        crate::json_bytes::exact_json_bytes(&source, crate::paging::PAGE_ENVELOPE_RESERVE_BYTES)
            .is_err()
    );
}

#[test]
fn admitted_tree_uses_its_original_chunk_and_omission_preserves_the_minimum_page() {
    let tree =
        Bytes::from_static(br#"{"stageId":"1.7","state":"RUNNING","done":false,"subStages":[]}"#);
    let uris = PageUris::new("http://localhost:80", "query");
    let build = |tree| {
        let mut page = envelope(
            "query",
            &uris.info,
            Some((&uris, 12)),
            "RUNNING",
            None,
            Some("INSERT"),
        );
        page.update_count = Some(5);
        page.stats.apply_execution(&StatementExecutionSnapshot {
            scheduled: Some(true),
            nodes: Some(1),
            counters: TaskExecutionCounters::default(),
            memory: Default::default(),
            output_stage: None,
        });
        page_chunks(
            page,
            Some(&Bytes::from_static(br#"[{"name":"rows"}]"#)),
            Some(Bytes::from_static(b"[5]")),
            tree,
            PageEnvelopeStorage::Control,
        )
    };
    let chunks = build(Some(tree.clone()));
    assert!(chunks.iter().any(|chunk| chunk.as_ptr() == tree.as_ptr()));
    let decode = |chunks: &[Bytes]| {
        let wire = chunks
            .iter()
            .flat_map(|chunk| chunk.iter().copied())
            .collect::<Vec<_>>();
        serde_json::from_slice::<serde_json::Value>(&wire).unwrap()
    };
    let mut with_tree = decode(&chunks);
    let stage = with_tree["stats"]
        .as_object_mut()
        .unwrap()
        .remove("rootStage")
        .unwrap();
    assert_eq!(stage["stageId"], "1.7");
    assert_eq!(with_tree, decode(&build(None)));
    assert_eq!(with_tree["updateCount"], 5);
    assert_eq!(with_tree["data"], serde_json::json!([[5]]));
    assert!(with_tree["stats"].get("processedRows").is_none());
}

#[test]
fn uri_budget_counts_json_escaping_and_the_widest_successor() {
    let base = "https://public.example/quote\"\\\t";
    let uris = PageUris::new(base, "query");
    let info = format!("{base}/v1/query/query");
    let next = format!(
        "{base}/v1/statement/executing/query/{}/{}",
        uris.slug(u64::MAX),
        u64::MAX
    );
    let info_len = serde_json::to_vec(&info).unwrap().len();
    let next_len = serde_json::to_vec(&next).unwrap().len();
    assert_eq!(
        uris.terminal_bytes() as usize,
        PAGE_ENVELOPE_RESERVE_BYTES + info_len
    );
    assert_eq!(
        uris.continuing_bytes as usize,
        PAGE_ENVELOPE_RESERVE_BYTES + info_len + next_len
    );
    let value = envelope(
        "query",
        &uris.info,
        Some((&uris, u64::MAX)),
        "RUNNING",
        None,
        None,
    );
    let chunks = page_chunks(value, None, None, None, PageEnvelopeStorage::Control);
    let decoded: serde_json::Value = serde_json::from_slice(&chunks.concat()).unwrap();
    assert_eq!(decoded["infoUri"], info);
    assert_eq!(decoded["nextUri"], next);
}
