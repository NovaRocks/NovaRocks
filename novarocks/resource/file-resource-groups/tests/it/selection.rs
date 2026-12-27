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

use std::sync::Arc;

use novarocks_file_resource_groups::{ExpansionError, FileConfiguration};
use novarocks_resource_group_types::{ClientTags, RequestEstimates, SelectionCriteria};
use serde_json::{Value, json};

use crate::{accepted, file, fixtures::request, group};

fn rules(mut first: Value, name: &str) -> Arc<FileConfiguration> {
    first["group"] = json!(name);
    Arc::new(accepted(&file(
        vec![group(name, json!({})), group("other", json!({}))],
        vec![first, json!({"group": "other"})],
    )))
}

fn matches(rule: &Value, input: SelectionCriteria<'_>) -> bool {
    rules(rule.clone(), "yes")
        .select(input)
        .unwrap()
        .unwrap()
        .path()
        == ["yes"]
}

#[test]
fn condition_order_and_empty_selectors() {
    let tags = ClientTags::new();
    let mut document = file(vec![group("a", json!({})), group("b", json!({}))], vec![]);
    assert!(
        Arc::new(accepted(&document))
            .select(request(&tags))
            .unwrap()
            .is_none()
    );
    document["selectors"] = json!([{"user":"alice.*","group":"a"},{"source":"jdbc.*","group":"b"}]);
    for expected in ["a", "b"] {
        let file = Arc::new(accepted(&document));
        assert_eq!(
            file.select(request(&tags)).unwrap().unwrap().path(),
            [expected]
        );
        document["selectors"].as_array_mut().unwrap().reverse();
    }
}

#[test]
fn text_is_the_whole_submission_and_tags_are_case_sensitive() {
    let rule = json!({"queryText":"EXECUTE p","queryType":"SELECT","clientTags":["A","a","a"]});
    let tags = ClientTags::from(["b".into(), "a".into(), "A".into()]);
    assert!(matches(&rule, request(&tags)));
    for tag in ["A", "a"] {
        assert!(!matches(
            &rule,
            request(&ClientTags::from([tag.to_owned()]))
        ));
    }
    for text in ["EXECUTE p  ", "EXECUTE p\n", "EXECUTE p;"] {
        let mut input = request(&tags);
        input.query_text = text;
        assert!(!matches(&rule, input));
    }
    for (kind, expected) in [
        (json!({"queryType":"SELECT"}), false),
        (json!({"queryType":null}), true),
        (json!({}), true),
    ] {
        let mut input = request(&tags);
        input.query_type = None;
        assert_eq!(matches(&kind, input), expected);
    }
    let mut input = request(&tags);
    input.query_text = "Select 1\nFROM t";
    assert!(matches(&json!({"queryText":"(?is)select.*from t"}), input));
}

#[test]
fn absent_identity_and_source_are_empty_but_a_group_must_exist() {
    let tags = ClientTags::new();
    for (groups, expected) in [
        (vec![], false),
        (vec!["admins".into()], false),
        (vec!["staff".into(), "admin".into()], true),
    ] {
        let mut input = request(&tags);
        input.groups = &groups;
        input.authenticated_user = None;
        input.source = None;
        assert_eq!(
            matches(
                &json!({"userGroup":"admin","authenticatedUser":"^$","source":"^$"}),
                input
            ),
            expected
        );
    }
}

#[test]
fn estimate_ranges_require_values_and_include_both_bounds() {
    let tags = ClientTags::new();
    let selected = |estimate: Value, estimates: RequestEstimates| {
        let mut input = request(&tags);
        input.estimates = estimates;
        matches(&json!({"selectorResourceEstimate":estimate}), input)
    };
    assert!(selected(json!({}), RequestEstimates::default()));
    for (field, unit) in [
        ("cpuTime", "ms"),
        ("executionTime", "ms"),
        ("peakMemory", "B"),
    ] {
        let value = |n| RequestEstimates {
            execution_millis: (field == "executionTime").then_some(n),
            cpu_millis: (field == "cpuTime").then_some(n),
            peak_bytes: (field == "peakMemory").then_some(n),
        };
        let min = format!("1{unit}");
        let max = format!("2{unit}");
        assert!(!selected(json!({field:{}}), RequestEstimates::default()));
        assert!(selected(json!({field:{}}), value(0)));
        for n in 0..=3 {
            assert_eq!(
                selected(json!({field:{"min":min,"max":max}}), value(n)),
                (1..=2).contains(&n)
            );
            assert_eq!(selected(json!({field:{"min":min}}), value(n)), n >= 1);
            assert_eq!(selected(json!({field:{"max":max}}), value(n)), n <= 2);
        }
    }
    for (millis, bound, expected) in [
        (1, "500us", false),
        (1, "1ms", true),
        (0, "-0ms", false),
        (0, "0ms", true),
    ] {
        assert_eq!(
            selected(
                json!({"cpuTime":{"max":bound}}),
                RequestEstimates {
                    cpu_millis: Some(millis),
                    ..Default::default()
                }
            ),
            expected
        );
    }
}

#[test]
fn only_a_complete_match_expands_its_referenced_groups() {
    let condition = json!({"source":"jdbc(?:#(?<tool>.*))?", "clientTags":["bi"]});
    let dynamic = rules(condition.clone(), "bi-${tool}");
    let tags = ClientTags::from(["bi".into()]);
    let from = |source| SelectionCriteria {
        source: Some(source),
        ..request(&tags)
    };
    for (source, expected) in [
        ("jdbc#red", "bi-red"),
        ("jdbc#", "bi-"),
        ("jdbc#a.b${USER}", "bi-a.b${USER}"),
    ] {
        assert_eq!(
            dynamic.select(from(source)).unwrap().unwrap().path(),
            [expected]
        );
    }
    let no_tags = ClientTags::new();
    let missing = SelectionCriteria {
        source: Some("jdbc"),
        ..request(&no_tags)
    };
    assert_eq!(dynamic.select(missing).unwrap().unwrap().path(), ["other"]);
    assert!(matches!(
        dynamic.select(from("jdbc")),
        Err(ExpansionError::MissingCapture)
    ));
    assert_eq!(
        rules(condition, "static")
            .select(from("jdbc"))
            .unwrap()
            .unwrap()
            .path(),
        ["static"]
    );
    let absent = || SelectionCriteria {
        source: None,
        ..request(&tags)
    };
    assert_eq!(
        rules(json!({}), "src-${SOURCE}")
            .select(absent())
            .unwrap()
            .unwrap()
            .path(),
        ["src-"]
    );
    assert!(matches!(
        rules(json!({}), "${SOURCE}").select(absent()),
        Err(ExpansionError::EmptySegment)
    ));
    assert_eq!(
        rules(json!({}), "${USER}-${SOURCE}")
            .select(request(&tags))
            .unwrap()
            .unwrap()
            .path(),
        ["alice.smith-jdbc#bi.v2"]
    );
}

#[test]
fn concurrent_selections_outlive_their_independent_requests() {
    let config = rules(json!({"user":"(?<u>.*)","source":"(?<s>.*)"}), "${u}-${s}");
    std::thread::scope(|scope| {
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let config = &config;
                scope.spawn(move || {
                    let name = format!("user.{i}");
                    let source = format!("tool.{i}");
                    let tags = ClientTags::new();
                    let input = SelectionCriteria {
                        user: &name,
                        source: Some(&source),
                        ..request(&tags)
                    };
                    config.select(input).unwrap().unwrap()
                })
            })
            .collect();
        for (i, task) in tasks.into_iter().enumerate() {
            let selected = task.join().unwrap();
            assert_eq!(selected.path(), [format!("user.{i}-tool.{i}")]);
            assert_eq!(selected.configure().hard_concurrency_limit, 1);
        }
    });
}

#[test]
fn equal_paths_retain_their_respective_template_settings() {
    let config = Arc::new(accepted(&file(
        vec![group(
            "global",
            json!({
                "subGroups":[group("${USER}",json!({"softConcurrencyLimit":0,"maxQueued":0,"jmxExport":false})),
                            group("alice",json!({"hardConcurrencyLimit":2}))]
            }),
        )],
        vec![
            json!({"source":"dynamic","group":"global.${USER}"}),
            json!({"source":"static","group":"global.alice"}),
            json!({"group":"global"}),
        ],
    )));
    let tags = ClientTags::new();
    let choose = |source| {
        config
            .select(SelectionCriteria {
                source: Some(source),
                user: "alice",
                ..request(&tags)
            })
            .unwrap()
            .unwrap()
    };
    let dynamic = choose("dynamic");
    let fixed = choose("static");
    let parent = choose("parent");
    assert_eq!(parent.path(), ["global"]);
    assert_eq!(parent.path(), dynamic.parent_context().unwrap().path());
    assert_eq!(fixed.path(), ["global", "alice"]);
    assert_eq!(dynamic.path(), fixed.path());
    let explicit = dynamic.configure();
    assert_eq!(explicit.hard_concurrency_limit, 1);
    assert_eq!(explicit.soft_concurrency_limit, Some(0));
    assert_eq!(explicit.max_queued, Some(0));
    assert_eq!(explicit.jmx_export, Some(false));
    let omitted = fixed.configure();
    assert_eq!(omitted.hard_concurrency_limit, 2);
    assert!(omitted.soft_concurrency_limit.is_none() && omitted.max_queued.is_none());
    assert!(omitted.soft_memory_limit.is_none() && omitted.jmx_export.is_none());
    assert!(omitted.cpu_quota_period.is_none() && omitted.scheduling_weight.is_none());
    assert_eq!(dynamic.configure().hard_concurrency_limit, 1);
}

#[test]
fn a_dot_in_a_value_does_not_introduce_a_parent() {
    let config = Arc::new(accepted(&file(
        vec![group(
            "global",
            json!({
                "subGroups":[group("${SOURCE}",json!({})),
                            group("a",json!({"subGroups":[group("b",json!({"hardConcurrencyLimit":2}))]}))]
            }),
        )],
        vec![
            json!({"user":"dynamic","group":"global.${SOURCE}"}),
            json!({"user":"static","group":"global.a.b"}),
        ],
    )));
    let tags = ClientTags::new();
    let choose = |user| {
        config
            .select(SelectionCriteria {
                source: Some("a.b"),
                user,
                ..request(&tags)
            })
            .unwrap()
            .unwrap()
    };
    let dynamic = choose("dynamic");
    let fixed = choose("static");
    assert_eq!(dynamic.path(), ["global", "a.b"]);
    assert_eq!(fixed.path(), ["global", "a", "b"]);
    assert_eq!(dynamic.parent_context().unwrap().path(), ["global"]);
    assert_eq!(fixed.parent_context().unwrap().path(), ["global", "a"]);
    assert_eq!(dynamic.configure().hard_concurrency_limit, 1);
    assert_eq!(fixed.configure().hard_concurrency_limit, 2);
}

#[test]
fn interactive_and_batch_use_their_own_memory_fractions() {
    use novarocks_file_resource_groups::SoftMemoryLimit;
    let config = Arc::new(accepted(&json!({
        "rootGroups":[{"name":"global","hardConcurrencyLimit":8,"maxQueued":4,
            "softMemoryLimit":"80%","schedulingPolicy":"fair",
            "subGroups":[
                {"name":"interactive","hardConcurrencyLimit":4,"maxQueued":2,"softMemoryLimit":"30%"},
                {"name":"batch","hardConcurrencyLimit":4,"maxQueued":2,"softMemoryLimit":"60%"}
            ]}],
        "selectors":[{"source":"jdbc.*","group":"global.interactive"},{"group":"global.batch"}]
    })));
    let tags = ClientTags::new();
    for (source, leaf, fraction) in [("jdbc-ui", "interactive", 0.3), ("daily", "batch", 0.6)] {
        let selected = config
            .select(SelectionCriteria {
                source: Some(source),
                ..request(&tags)
            })
            .unwrap()
            .unwrap();
        assert_eq!(selected.path(), ["global", leaf]);
        assert_eq!(
            selected.configure().soft_memory_limit,
            Some(SoftMemoryLimit::Fraction(fraction))
        );
    }
}
