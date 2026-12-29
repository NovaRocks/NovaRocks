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
use novarocks_result_types::{ClientPresentationFamily, RenderType};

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
        assert_eq!(local.row_count(), 2);
        assert_eq!(
            local.client_render().columns()[0].field.render_type,
            RenderType::String
        );
    });
}
