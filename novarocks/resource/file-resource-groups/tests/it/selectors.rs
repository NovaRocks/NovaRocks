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

use novarocks_file_resource_groups::{
    FileConfiguration, PatternField, QueryType, QueryTypeCondition, Selector, VariableSource,
};
use serde_json::{Value, json};

use crate::{accepted, file, group, refused};

fn document(selector: Value) -> Value {
    let child = |name: &str| group(name, json!({}));
    file(
        vec![group(
            "a",
            json!({"subGroups": [child("${USER}"), child("bi-${tool}"), child("b")]}),
        )],
        vec![selector],
    )
}

fn load(selector: Value) -> FileConfiguration {
    accepted(&document(selector))
}

#[test]
fn an_empty_expression_is_no_condition() {
    for field in [
        "user",
        "userGroup",
        "originalUser",
        "authenticatedUser",
        "source",
        "queryText",
    ] {
        let present = |selector: &Selector| {
            [
                &selector.user,
                &selector.user_group,
                &selector.original_user,
                &selector.authenticated_user,
                &selector.source,
                &selector.query_text,
            ]
            .iter()
            .filter(|pattern| pattern.is_some())
            .count()
        };
        assert_eq!(
            present(&load(json!({field: "", "group": "a"})).selectors()[0]),
            0
        );
        assert_eq!(
            present(&load(json!({field: " ", "group": "a"})).selectors()[0]),
            1
        );
        refused(
            &document(json!({field: "a(", "group": "a"})),
            &format!("selectors[0].{field}"),
            "Unclosed group near index 1",
        );
    }
    let config = load(json!({"source": " ", "group": "a"}));
    let blank = &config.selectors()[0];
    let source = blank.source.as_ref().unwrap();
    assert!(source.is_match(" ") && !source.is_match(""));
}

#[test]
fn leading_flags_apply_to_the_condition() {
    let config = load(json!({
        "queryText": "(?is).*from tablex.*", "source": "(?i)ETL", "group": "a"
    }));
    let selector = &config.selectors()[0];
    assert!(
        selector
            .query_text
            .as_ref()
            .unwrap()
            .is_match("SELECT 1\nFROM tableX\n")
    );
    assert!(selector.source.as_ref().unwrap().is_match("etl"));
}

#[test]
fn query_types_ignore_case_and_cover_trino_484() {
    for (text, expected) in [
        ("SELECT", QueryType::Select),
        ("Explain", QueryType::Explain),
        ("describe", QueryType::Describe),
        ("insert", QueryType::Insert),
        ("update", QueryType::Update),
        ("delete", QueryType::Delete),
        ("analyze", QueryType::Analyze),
        ("data_definition", QueryType::DataDefinition),
        ("alter_table_execute", QueryType::AlterTableExecute),
        ("merge", QueryType::Merge),
        ("DATA_DEFıNITION", QueryType::DataDefinition),
    ] {
        let config = load(json!({"queryType": text, "group": "a"}));
        let selector = &config.selectors()[0];
        assert_eq!(
            selector.query_type,
            Some(QueryTypeCondition::Is(expected)),
            "{text}"
        );
    }
    let config = load(json!({"queryType": "DATA_DEﬁNITION", "group": "a"}));
    assert_eq!(
        config.selectors()[0].query_type,
        Some(QueryTypeCondition::Never)
    );
    refused(
        &document(json!({"queryType":"DATA_DEﬁNITION", "group":"a.c"})),
        "selectors[0].group",
        "No configured group",
    );
    for text in ["", " select", "ctas", "data definition"] {
        refused(
            &document(json!({"queryType": text, "group": "a"})),
            "selectors[0].queryType",
            "query type",
        );
    }
}

#[test]
fn client_tags_are_a_list_of_strings() {
    let config = load(json!({"clientTags": ["b", "", "a"], "group": "a"}));
    let selector = &config.selectors()[0];
    assert_eq!(selector.client_tags, ["b", "", "a"]);
    refused(
        &document(json!({"clientTags": ["a", null], "group": "a"})),
        "selectors[0].clientTags[1]",
        "null",
    );
    refused(
        &document(json!({"clientTags": ["a", 1], "group": "a"})),
        "selectors[0].clientTags[1]",
        "string",
    );
    refused(
        &document(json!({"clientTags": "a", "group": "a"})),
        "selectors[0].clientTags",
        "list",
    );
}

#[test]
fn resource_estimates_keep_each_bound_and_empty_ranges() {
    let config = load(json!({
        "selectorResourceEstimate": {
            "executionTime": {"min": "5m", "max": "1m"},
            "cpuTime": {},
            "peakMemory": {"max": "1MB"},
        },
        "group": "a",
    }));
    let estimates = config.selectors()[0].resource_estimates.unwrap();
    // Trino does not compare the bounds, so such a range never matches.
    let execution = estimates.execution_time.unwrap();
    assert_eq!(execution.min.unwrap().millis(), 300_000.0);
    assert_eq!(execution.max.unwrap().millis(), 60_000.0);
    let cpu = estimates.cpu_time.expect("an empty range is a condition");
    assert!(cpu.min.is_none() && cpu.max.is_none());
    let memory = estimates.peak_memory.unwrap();
    assert_eq!((memory.min, memory.max), (None, Some(1 << 20)));

    let config = load(json!({"selectorResourceEstimate": {}, "group": "a"}));
    let empty = &config.selectors()[0];
    assert!(empty.resource_estimates.unwrap().cpu_time.is_none());
    refused(
        &document(json!({
            "selectorResourceEstimate": {"cpuTime": {"min": "5"}}, "group": "a"
        })),
        "selectors[0].selectorResourceEstimate.cpuTime.min",
        "duration",
    );
    refused(
        &document(json!({"selectorResourceEstimate": [], "group": "a"})),
        "selectors[0].selectorResourceEstimate",
        "object",
    );
}

#[test]
fn targets_follow_the_configured_names_literally() {
    let config = load(json!({"group": "a.${USER}"}));
    let selector = &config.selectors()[0];
    assert_eq!(selector.target.len(), 2);
    assert_eq!(selector.target[1].name.as_str(), "${USER}");
    for (target, reason) in [
        ("a.c", "No configured group matches c in a.c"),
        ("b", "No configured group matches b in b"),
        ("A", "No configured group"),
        ("a.b.c", "No configured group matches c"),
        ("a.${SOURCE}", "No configured group"),
        ("", "empty"),
        ("a..b", "empty"),
        ("a.b.", "empty"),
        ("a.$b", "only allowed in a variable"),
    ] {
        refused(
            &document(json!({"group": target})),
            "selectors[0].group",
            reason,
        );
    }
}

#[test]
fn variables_belong_to_one_selector_and_have_one_definition() {
    let config = load(json!({
        "user": "(x)?(?<team>[a-z]+)_.*", "source": "jdbc#(?<tool>.*)", "group": "a.bi-${tool}"
    }));
    let selector = &config.selectors()[0];
    assert_eq!(selector.variables["USER"], VariableSource::User);
    assert_eq!(selector.variables["SOURCE"], VariableSource::Source);
    assert_eq!(
        selector.variables["team"],
        VariableSource::Capture {
            field: PatternField::User,
            group: 2
        }
    );

    let mut twice = document(json!({"source": "(?<tool>.*)", "group": "a.bi-${tool}"}));
    let other = json!({"user": "(?<tool>.*)", "group": "a.bi-${tool}"});
    twice["selectors"].as_array_mut().unwrap().push(other);
    assert_eq!(accepted(&twice).selectors().len(), 2);

    for (selector, field, reason) in [
        (
            json!({"user": "(?<tool>.*)", "queryText": "(?<tool>.*)", "group": "a"}),
            "queryText",
            "tool is already defined",
        ),
        (
            json!({"source": "(?<tool>a)(?<tool>b)", "group": "a"}),
            "source",
            "Duplicate group name",
        ),
        (
            json!({"source": "(?<USER>.*)", "group": "a"}),
            "source",
            "USER is already defined",
        ),
        (
            json!({"source": "(?<user>.*)", "group": "a.bi-${tool}"}),
            "group",
            "tool is not defined",
        ),
        // Users belong to several groups, so this condition has no variables.
        (
            json!({"userGroup": "(?<tool>.*)", "group": "a.bi-${tool}"}),
            "group",
            "tool is not defined",
        ),
        // Only characters of a class, although the text looks like a group.
        (
            json!({"source": "[(?<tool>)]*", "group": "a.bi-${tool}"}),
            "group",
            "tool is not defined",
        ),
    ] {
        refused(
            &document(selector),
            &format!("selectors[0].{field}"),
            reason,
        );
    }
}

#[test]
fn a_repeated_group_is_refused_only_when_the_target_uses_it() {
    refused(
        &document(json!({"source": "jdbc#(?<tool>[a-z])+", "group": "a.bi-${tool}"})),
        "selectors[0].source",
        "repetition cannot be used near index 19",
    );
    load(json!({"source": "jdbc#(?<tool>[a-z])+", "group": "a.b"}));
    load(json!({"source": "jdbc#(?<tool>[a-z]+)", "group": "a.bi-${tool}"}));
}
