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

use novarocks_file_resource_groups::{FileConfiguration, SoftMemoryLimit};
use serde_json::{Value, json};

use crate::{accepted, file, group, refused};

fn only(fields: Value) -> Value {
    file(vec![group("a", fields)], vec![])
}

#[test]
fn null_is_the_same_as_an_omitted_optional_field() {
    let configuration = accepted(&json!({
        "rootGroups": [{
            "name": "a", "hardConcurrencyLimit": null, "maxRunning": 3,
            "softConcurrencyLimit": null, "maxQueued": null, "schedulingPolicy": null,
            "schedulingWeight": null, "softMemoryLimit": null, "softCpuLimit": null,
            "hardCpuLimit": null, "hardPhysicalDataScanLimit": null, "jmxExport": null,
            "subGroups": null,
        }],
        "selectors": [{
            "user": null, "userGroup": null, "originalUser": null, "authenticatedUser": null,
            "source": null, "queryText": null, "queryType": null, "clientTags": null,
            "selectorResourceEstimate": null, "group": "a",
        }],
        "cpuQuotaPeriod": null, "physicalDataScanQuotaPeriod": null,
    }));
    let group = configuration.group(configuration.roots()[0]);
    assert_eq!(group.hard_concurrency_limit, 3);
    assert_eq!(group.max_queued, None);
    assert_eq!(group.jmx_export, None);
    assert!(group.children.is_empty());
    let selector = &configuration.selectors()[0];
    assert!(selector.source.is_none() && selector.resource_estimates.is_none());
    assert!(selector.client_tags.is_empty());
}

#[test]
fn required_fields_and_list_elements_cannot_be_null() {
    refused(&json!({"selectors": []}), "rootGroups", "required");
    refused(&json!({"rootGroups": []}), "selectors", "required");
    refused(
        &json!({"rootGroups": null, "selectors": []}),
        "rootGroups",
        "required",
    );
    refused(
        &json!({"rootGroups": [{"hardConcurrencyLimit": 1}], "selectors": []}),
        "rootGroups[0].name",
        "required",
    );
    refused(
        &only(json!({"name": null})),
        "rootGroups[0].name",
        "required",
    );
    refused(
        &only(json!({"hardConcurrencyLimit": null})),
        "rootGroups[0].hardConcurrencyLimit",
        "required",
    );
    refused(
        &file(vec![], vec![json!({})]),
        "selectors[0].group",
        "required",
    );
    refused(&file(vec![Value::Null], vec![]), "rootGroups[0]", "null");
    refused(&file(vec![], vec![Value::Null]), "selectors[0]", "null");
    refused(
        &only(json!({"subGroups": [group("b", json!({})), null]})),
        "rootGroups[0].subGroups[1]",
        "null",
    );
    let empty = accepted(&file(vec![], vec![]));
    assert!(empty.roots().is_empty() && empty.selectors().is_empty());
}

#[test]
fn scalars_accept_only_their_native_json_type() {
    for (field, values, reason) in [
        (
            "hardConcurrencyLimit",
            vec![
                json!("2"),
                json!(""),
                json!(1.0),
                json!(1.5),
                json!(true),
                json!([1]),
                json!(2_147_483_648_i64),
                json!(-2_147_483_649_i64),
                json!(u64::MAX),
            ],
            "32-bit integer",
        ),
        ("maxQueued", vec![json!("2")], "32-bit integer"),
        ("maxRunning", vec![json!("2")], "32-bit integer"),
        (
            "jmxExport",
            vec![json!("true"), json!(""), json!(1), json!(0)],
            "true or false",
        ),
        ("name", vec![json!(1), json!(true)], "string"),
        ("softMemoryLimit", vec![json!(1024)], "string"),
        ("schedulingPolicy", vec![json!(0)], "string"),
        ("softCpuLimit", vec![json!(10)], "string"),
        ("subGroups", vec![json!({}), json!("")], "list"),
    ] {
        for value in values {
            refused(
                &only(json!({field: value})),
                &format!("rootGroups[0].{field}"),
                reason,
            );
        }
    }
    let configuration = accepted(&only(json!({"hardConcurrencyLimit": i32::MAX})));
    let group = configuration.group(configuration.roots()[0]);
    assert_eq!(group.hard_concurrency_limit, 2_147_483_647);
    refused(&file(vec![json!([])], vec![]), "rootGroups[0]", "object");
}

#[test]
fn negative_zero_is_a_native_integer() {
    let text = r#"{"rootGroups": [{"name": "a", "hardConcurrencyLimit": -0}], "selectors": []}"#;
    let configuration = FileConfiguration::parse(text.as_bytes()).unwrap();
    let group = configuration.group(configuration.roots()[0]);
    assert_eq!(group.hard_concurrency_limit, 0);
}

#[test]
fn memory_limits_distinguish_bytes_and_percentages() {
    for (text, expected) in [
        ("0B", SoftMemoryLimit::Bytes(0)),
        ("1.5kB", SoftMemoryLimit::Bytes(1536)),
        ("10GB", SoftMemoryLimit::Bytes(10 << 30)),
        ("0%", SoftMemoryLimit::Fraction(0.0)),
        ("12.5%", SoftMemoryLimit::Fraction(0.125)),
        ("007%", SoftMemoryLimit::Fraction(0.07)),
        ("100%", SoftMemoryLimit::Fraction(1.0)),
        ("100.0%", SoftMemoryLimit::Fraction(1.0)),
    ] {
        let configuration = accepted(&only(json!({"softMemoryLimit": text})));
        let group = configuration.group(configuration.roots()[0]);
        assert_eq!(group.soft_memory_limit, Some(expected), "{text}");
    }
    for (text, reason) in [
        ("100.1%", "greater than 100%"),
        ("999%", "greater than 100%"),
        ("1000%", "data size"),
        ("-1%", "data size"),
        ("1.%", "data size"),
        (".5%", "data size"),
        ("50 %", "data size"),
        (" 50%", "data size"),
        ("1e1%", "data size"),
        ("", "data size"),
        ("10", "data size"),
        ("1gb", "data size"),
    ] {
        refused(
            &only(json!({"softMemoryLimit": text})),
            "rootGroups[0].softMemoryLimit",
            reason,
        );
    }
}

#[test]
fn unknown_fields_are_refused_at_every_level() {
    let mut document = only(json!({}));
    document["cpuquotaPeriod"] = json!("1h");
    refused(&document, "cpuquotaPeriod", "Unknown");
    refused(
        &only(json!({"MaxQueued": 1})),
        "rootGroups[0].MaxQueued",
        "Unknown",
    );
    refused(
        &only(json!({"maxFoo": null})),
        "rootGroups[0].maxFoo",
        "Unknown",
    );
    let selector = |fields: Value| {
        let mut selector = json!({"group": "a"});
        let object = selector.as_object_mut().unwrap();
        object.extend(fields.as_object().unwrap().clone());
        file(vec![group("a", json!({}))], vec![selector])
    };
    refused(
        &selector(json!({"users": "x"})),
        "selectors[0].users",
        "Unknown",
    );
    refused(
        &selector(json!({"selectorResourceEstimate": {"cpu": {}}})),
        "selectors[0].selectorResourceEstimate.cpu",
        "Unknown",
    );
    refused(
        &selector(json!({"selectorResourceEstimate": {"cpuTime": {"minimum": "1s"}}})),
        "selectors[0].selectorResourceEstimate.cpuTime.minimum",
        "Unknown",
    );
}

#[test]
fn the_last_repeated_field_wins() {
    let configuration = FileConfiguration::parse(
        br#"{"rootGroups": [{"name": "x", "name": "a", "hardConcurrencyLimit": -1, "hardConcurrencyLimit": 2}], "selectors": []}"#,
    )
    .unwrap();
    let group = configuration.group(configuration.roots()[0]);
    assert_eq!(group.name.as_str(), "a");
    assert_eq!(group.hard_concurrency_limit, 2);
}

#[test]
fn syntax_errors_have_a_line_and_column_without_quoting_the_file() {
    for (text, line, column, reason) in [
        ("{\"rootGroups\": [],\n  secret}", 2, 3, "syntax"),
        ("{\"rootGroups\": [], \"selectors\": []} x", 1, 37, "syntax"),
        ("{\"rootGroups\": [", 1, 16, "incomplete"),
        ("", 1, 0, "incomplete"),
        ("{\"a\": \"\\ud800\"}", 1, 14, "syntax"),
    ] {
        let error = FileConfiguration::parse(text.as_bytes()).unwrap_err();
        assert_eq!(error.path, None, "{text}");
        assert_eq!(
            (error.line, error.column),
            (Some(line), Some(column)),
            "{text}: {error}"
        );
        assert!(error.reason.contains(reason), "{text}: {error}");
        assert!(!error.to_string().contains("secret"));
    }
}

#[test]
fn only_plain_utf8_documents_are_read() {
    let text = "{\"rootGroups\": [], \"selectors\": []}";
    let utf16 = |bytes: fn(u16) -> [u8; 2]| text.encode_utf16().flat_map(bytes).collect::<Vec<_>>();
    let mut marked = "\u{feff}".as_bytes().to_vec();
    marked.extend(text.as_bytes());
    let mut utf16_marked = vec![0xff, 0xfe];
    utf16_marked.extend(utf16(u16::to_le_bytes));
    for bytes in [
        marked,
        utf16(u16::to_le_bytes),
        utf16(u16::to_be_bytes),
        utf16_marked,
        b"{\"rootGroups\": \"\xe9\"}".to_vec(),
    ] {
        let error = FileConfiguration::parse(&bytes).unwrap_err();
        assert!(error.reason.contains("UTF-8"), "{error}");
        assert_eq!(error.line, None);
    }
}

#[test]
fn nesting_uses_the_limit_of_the_json_library() {
    let nested = |levels: usize| {
        let mut inner = group("g", json!({}));
        for _ in 1..levels {
            inner = group("g", json!({"subGroups": [inner]}));
        }
        file(vec![inner], vec![]).to_string()
    };
    let configuration = FileConfiguration::parse(nested(60).as_bytes()).unwrap();
    assert_eq!(configuration.groups().count(), 60);
    let error = FileConfiguration::parse(nested(70).as_bytes()).unwrap_err();
    assert!(error.reason.contains("nested too deeply"), "{error}");
}
