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
    let uris = PageUris::new(crate::QueryInfoPage::Details, base, id);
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
            committed_write_rows: Some(u64::MAX),
            unknown_write_rows: Some(u64::MAX),
            cpu_time_nanos: Some(u64::MAX),
            blocked_drivers: Some(u64::MAX),
            waiting_for_memory: Some(true),
            ..Default::default()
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
    assert_eq!(decoded["warnings"], serde_json::json!([]));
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
    let uris = PageUris::new(
        crate::QueryInfoPage::Details,
        "http://localhost:80",
        "query",
    );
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
    let uris = PageUris::new(crate::QueryInfoPage::Details, base, "query");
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

#[test]
fn logical_warning_fits_the_data_and_terminal_reserves_with_long_public_uris() {
    use crate::paging::PagePipeline;
    use novarocks_query::{api::LogicalDeprecation, cancellation::deadlines::StatementService};
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_query_results::ResultWindowClass;
    use novarocks_result_types::BorrowedPayloadSpan;
    use std::{num::NonZeroU32, sync::Arc};

    let host = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    host.admission.open();
    let (root, window) = host.test_window(ResultWindowClass::Local);
    let alias = window.retain_alias();
    let mut pipeline = PagePipeline::new(alias.clone(), Arc::new(tokio::sync::Notify::new()));
    let columns = Bytes::from_static(
        br#"[{"name":"Query Plan","type":"varchar(2)","typeSignature":{"rawType":"varchar","arguments":[{"kind":"LONG","value":2}]}}]"#,
    );
    let row = br#"["{}"]"#;
    pipeline
        .append(BorrowedPayloadSpan {
            starts_row: NonZeroU32::new(row.len() as u32),
            bytes: row,
            completes_row: true,
        })
        .unwrap();
    let data = pipeline.take_rows().unwrap();
    let terminal = BoundedJsonBytes::new(PAGE_ENVELOPE_RESERVE_BYTES).unwrap();
    let base = format!("https://public.example/{}", "p".repeat(128 * 1024));
    let id = "99991231_235959_99999_zzzzz";
    let uris = PageUris::new(crate::QueryInfoPage::Details, &base, id);
    for (state, token, rows, storage, budget) in [
        (
            "RUNNING",
            Some(u64::MAX),
            Some(data.rows),
            PageEnvelopeStorage::Data(data.envelope),
            uris.continuing_bytes,
        ),
        (
            "FINISHED",
            None,
            None,
            PageEnvelopeStorage::Terminal(terminal),
            uris.terminal_bytes(),
        ),
    ] {
        let mut page = envelope(id, &uris.info, token.map(|n| (&uris, n)), state, None, None);
        page.stats.elapsed_time_millis = u64::MAX;
        page.stats.queued_time_millis = u64::MAX;
        page.set_logical_deprecation(Some(LogicalDeprecation));
        let metadata = serde_json::to_vec(&page).unwrap();
        assert!(metadata.len() <= crate::paging::PAGE_ENVELOPE_METADATA_BYTES);
        let separate_bytes = columns.len() + rows.as_ref().map_or(0, Bytes::len);
        let chunks = page_chunks(page, Some(&columns), rows, None, storage);
        let bytes = chunks.concat();
        assert!((bytes.len() - separate_bytes) as u64 <= budget);
        let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            wire["warnings"],
            serde_json::json!([{
                "warningCode": {"code": 5, "name": "DEPRECATED_SYNTAX"},
                "message": "EXPLAIN TYPE LOGICAL is deprecated. Please use EXPLAIN TYPE DISTRIBUTED instead."
            }])
        );
        assert_eq!(wire["stats"]["state"], state);
        assert_eq!(wire["columns"][0]["type"], "varchar(2)");
        assert_eq!(wire["infoUri"], format!("{base}/v1/query/{id}"));
        assert!(wire.get("error").is_none());
        if let Some(token) = token {
            assert_eq!(wire["data"], serde_json::json!([["{}"]]));
            assert_eq!(
                wire["nextUri"],
                format!(
                    "{base}/v1/statement/executing/{id}/{}/{token}",
                    uris.slug(token)
                )
            );
        } else {
            assert!(wire.get("data").is_none());
            assert!(wire.get("nextUri").is_none());
        }
    }
    assert_eq!(alias.retained_payload_bytes(), 0);
    root.statement.settle();
}

#[test]
fn a_ui_link_keeps_the_prefix_and_leaves_the_continuation_alone() {
    let base = "https://gateway.example:8443/lake";
    let id = "20261230_010203_00004_abcde";
    let [details, ui] = [crate::QueryInfoPage::Details, crate::QueryInfoPage::WebUi]
        .map(|page| PageUris::new(page, base, id));
    let link = |uris: &PageUris| serde_json::from_slice::<String>(&uris.info).unwrap();
    assert_eq!(link(&details), format!("{base}/v1/query/{id}"));
    assert_eq!(link(&ui), format!("{base}/ui#/queries/{id}"));
    for uris in [&details, &ui] {
        let page = envelope(id, &uris.info, Some((uris, 1)), "RUNNING", None, None);
        let wire = page_chunks(page, None, None, None, PageEnvelopeStorage::Control).concat();
        let wire: serde_json::Value = serde_json::from_slice(&wire).unwrap();
        assert_eq!(wire["infoUri"], link(uris));
        assert_eq!(
            wire["nextUri"],
            format!("{base}/v1/statement/executing/{id}/{}/1", uris.slug(1))
        );
    }
}
