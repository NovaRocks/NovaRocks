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
use crate::cancellation::deadlines::StatementService;
use novarocks_query_admission::AdmissionConfig;
use novarocks_query_results::{ResultWindowAlias, ResultWindowClass};
use novarocks_result_render::{RenderErrorKind, RenderTurnStatus};
use novarocks_result_types::{ClientPresentationFamily, RenderType, RootProfileV1};

fn with_window(assertions: impl FnOnce(LocalResultProducer, &ResultWindowAlias)) {
    let host = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    host.admission.open();
    let (root, window) = host.test_window(ResultWindowClass::Local);
    let window = window.retain_alias();
    let producer = LocalResultProducer::try_new_with_error(
        &root.statement,
        window.clone(),
        ClientPresentationFamily::TrinoJson(Default::default()),
    )
    .unwrap();
    assertions(producer, &window);
    assert_eq!(window.retained_payload_bytes(), 0);
    root.statement.settle();
}

#[test]
fn plan_width_counts_document_code_points_and_delivers_one_string() {
    with_window(|producer, window| {
        let document = serde_json::json!({"table": "报表🍎", "escaped": "a\tb\n\""}).to_string();
        let mut body = String::with_capacity(2048);
        body.push_str(&document);
        let capacity = body.capacity() as u64;
        let local = producer.plan_cell(body).unwrap();
        assert!(local.logical_deprecation().is_none());
        let local = local.with_logical_deprecation();
        assert_eq!(
            local.logical_deprecation(),
            Some(crate::api::LogicalDeprecation)
        );
        assert!(window.retained_payload_bytes() >= capacity);
        assert_eq!(local.row_count(), 1);
        {
            let mut columns = local.columns();
            let column = columns.next().unwrap();
            assert_eq!(column.name, "Query Plan");
            assert!(!column.nullable);
            assert!(columns.next().is_none());
        }
        let width = u32::try_from(document.chars().count()).unwrap();
        assert_eq!(
            local.client_render().columns()[0].field.render_type,
            RenderType::BoundedCharacter(
                CharacterType::new(CharacterKind::Varchar, width).unwrap()
            ),
        );

        let mut cursor = local.into_cursor();
        let mut output = [0; 1024];
        let turn = cursor.step(&mut output).unwrap();
        assert_eq!(turn.completed_rows, 1);
        let row: Vec<String> = serde_json::from_slice(&output[4..turn.emitted_bytes]).unwrap();
        assert_eq!(row, [document]);
    });
}

#[test]
fn plan_width_obeys_bounded_varchar_range() {
    let max = CharacterType::MAX_VARCHAR_LENGTH as usize;
    assert!(plan_field(max).is_ok());
    assert!(plan_field(max + 1).is_err());
}

#[test]
fn cancelled_logical_plan_releases_its_original_window_without_a_row() {
    with_window(|producer, _| {
        let local = producer
            .plan_cell("{}".into())
            .unwrap()
            .with_logical_deprecation();
        let mut cursor = local.into_cursor();
        cursor.cancel();
        let error = cursor.step(&mut [0; 64]).unwrap_err();
        assert_eq!(error.kind, RenderErrorKind::Cancelled);
    });
}

#[test]
fn escaped_plan_cell_reaches_the_wire_limit_before_rejecting_one_more_byte() {
    let limit = RootProfileV1::ROW_PAYLOAD_BYTES as usize;
    let fixed = serde_json::to_vec(&[r#"{"p":""}"#]).unwrap().len();
    for extra in [0, 1] {
        with_window(|producer, _| {
            let mut document = String::with_capacity(limit);
            document.push_str(r#"{"p":""#);
            document.extend(std::iter::repeat_n('x', limit - fixed + extra));
            document.push_str(r#""}"#);
            let mut cursor = producer.plan_cell(document).unwrap().into_cursor();
            let mut output = vec![0; RootProfileV1::EMIT_BYTES_PER_TURN];
            let mut emitted = 0;
            let mut rows = 0;
            loop {
                let turn = match cursor.step(&mut output) {
                    Ok(turn) => turn,
                    Err(error) => {
                        assert_eq!(extra, 1);
                        assert_eq!(error.kind, RenderErrorKind::RowTooLarge);
                        assert_eq!((emitted, rows), (0, 0));
                        break;
                    }
                };
                emitted += turn.emitted_bytes;
                rows += turn.completed_rows;
                if turn.status == RenderTurnStatus::InputComplete {
                    assert_eq!(extra, 0);
                    assert_eq!((emitted, rows), (size_of::<u32>() + limit, 1));
                    break;
                }
            }
        });
    }
}

#[test]
fn refused_body_charge_releases_the_layout_receipt() {
    with_window(|producer, window| {
        let reserved = window.track_payload_bytes(u64::MAX - 4096).unwrap();
        let mut body = String::with_capacity(8192);
        body.push_str("{}");
        assert!(producer.plan_cell(body).is_err());
        assert_eq!(window.retained_payload_bytes(), reserved.bytes());
    });
}

#[test]
fn ordinary_plan_text_keeps_its_unbounded_multiline_declaration() {
    with_window(|producer, _| {
        let local = producer
            .string_result("Query Plan", &["line 1".into(), "line 2".into()])
            .unwrap();
        assert!(local.logical_deprecation().is_none());
        assert_eq!(local.row_count(), 2);
        assert_eq!(
            local.client_render().columns()[0].field.render_type,
            RenderType::String
        );
    });
}
