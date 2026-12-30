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

#[test]
fn capabilities_are_exact_and_observation_remains_available() {
    let mut input = headers();
    input.insert(
        "x-trino-client-capabilities",
        HeaderValue::from_static(
            "PARAMETRIC_DATETIME,PARAMETRIC_INTERVAL,VARIANT_BINARY,OTHER,VARIANT, parametric_datetime",
        ),
    );
    input.insert("x-trino-source", HeaderValue::from_static("cli"));
    input.insert("x-trino-client-tags", HeaderValue::from_static("a,b,a"));
    input.insert("x-trino-client-info", HeaderValue::from_static("tool info"));
    input.insert("x-trino-trace-token", HeaderValue::from_static(" trace-1 "));
    input.insert("x-trino-language", HeaderValue::from_static("en-US"));
    let mut request = parse(&input).unwrap();
    assert_eq!(request.sql(), "SELECT 1");
    assert_eq!(request.identity().user().as_ref(), "root");
    assert_eq!(
        request.session_value().unwrap().presentation(),
        &ClientPresentationFamily::TrinoJson(TrinoJsonFacts {
            parametric_datetime: true,
            parametric_interval: true,
            variant: true,
            variant_binary: true,
            number: false,
        })
    );
    assert_eq!(request.observation().source.as_deref(), Some("cli"));
    assert_eq!(
        request
            .observation()
            .client_tags
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert_eq!(
        request.observation().trace_token.as_deref(),
        Some("trace-1")
    );
}

#[test]
fn tags_retain_first_occurrence_order_for_observation_and_selection() {
    let mut input = headers();
    input.insert(
        "x-trino-client-tags",
        HeaderValue::from_static("b,a,b,A,, a"),
    );
    let mut request = parse(&input).unwrap();
    let observation = request.observation();
    let tags = &observation.client_tags;
    assert_eq!(tags.len(), 3);
    assert!(tags.contains("a") && tags.contains("A") && tags.contains("b"));
    assert!(!tags.contains("B") && !tags.contains(""));
    assert_eq!(
        tags.iter().map(String::as_str).collect::<Vec<_>>(),
        ["b", "a", "A"]
    );
    assert_eq!(
        serde_json::to_value(observation).unwrap()["client_tags"],
        serde_json::json!(["b", "a", "A"])
    );
    assert_eq!(
        request
            .take_selection_inputs()
            .client_tags
            .into_iter()
            .collect::<Vec<_>>(),
        ["b", "a", "A"]
    );
    let absent = parse(&headers()).unwrap();
    assert!(absent.observation().client_tags.is_empty());
    assert_eq!(
        serde_json::to_value(absent.observation()).unwrap()["client_tags"],
        serde_json::json!([])
    );
}

#[test]
fn source_preserves_absence_empty_and_untrimmed_text() {
    for source in [None, Some(""), Some(" jdbc#bi.v2 ")] {
        let mut input = headers();
        if let Some(value) = source {
            input.insert("x-trino-source", HeaderValue::from_static(value));
        }
        let mut request = parse(&input).unwrap();
        assert_eq!(request.observation().source.as_deref(), source);
        assert_eq!(request.take_selection_inputs().source.as_deref(), source);
    }
}

#[test]
fn language_and_zone_are_independent_between_statements() {
    for (language, zone) in [
        ("fr-FR", "America/New_York"),
        ("zh-Hans", "UTC"),
        ("en-US", "Asia/Shanghai"),
    ] {
        let mut input = headers();
        input.insert("x-trino-language", HeaderValue::from_static(language));
        input.insert("x-trino-time-zone", HeaderValue::from_static(zone));
        let mut request = parse(&input).unwrap();
        assert_eq!(request.observation().language.as_deref(), Some(language));
        let session = request.session_value().unwrap();
        assert_eq!(session.language(), Some(language));
        assert_eq!(session.time_zone().unwrap().name(), zone);
    }
}

#[test]
fn a_submission_keeps_public_values_and_never_credentials_or_other_statements() {
    let mut input = headers();
    for (name, value) in [
        ("x-trino-source", "cli"),
        ("x-trino-client-tags", "b,a"),
        ("x-trino-trace-token", "trace-1"),
        ("x-trino-catalog", "ice"),
        ("x-trino-schema", "db"),
        ("x-trino-session", "query_priority=2"),
        ("x-trino-extra-credential", "token=secret-credential"),
        (
            "x-trino-prepared-statement",
            "other=SELECT+secret_statement",
        ),
    ] {
        input.insert(name, HeaderValue::from_static(value));
    }
    let request = parse_secure(&input)
        .unwrap()
        .with_client_address(Some("192.0.2.9".into()));
    assert!(!format!("{request:?}").contains("secret-credential"));
    let submission = request.submission();
    assert_eq!(submission.source.as_deref(), Some("cli"));
    assert_eq!(
        submission.client_tags.iter().collect::<Vec<_>>(),
        ["b", "a"]
    );
    assert_eq!(submission.trace_token.as_deref(), Some("trace-1"));
    assert_eq!(submission.catalog.as_deref(), Some("ice"));
    assert_eq!(submission.schema.as_deref(), Some("db"));
    assert_eq!(submission.client_address.as_deref(), Some("192.0.2.9"));
    assert_eq!(
        submission.properties,
        [("query_priority".to_owned(), "2".to_owned())].into()
    );
}
