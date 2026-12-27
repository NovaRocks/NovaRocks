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

//! Every sample keeps the decision and the values that Trino 484 gives it.

use crate::{accepted, fixtures::request, group};
use novarocks_resource_group_types::{ClientTags, SelectionCriteria};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;

use novarocks_file_resource_groups::{
    ContentError, FileConfiguration, GroupTemplate, PatternField, QueryType, QueryTypeCondition,
    SchedulingPolicy, SoftMemoryLimit, VariableSource,
};

fn read(name: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/it/fixtures/trino-484")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path:?}: {error}"))
}

fn load(name: &str) -> Result<FileConfiguration, ContentError> {
    FileConfiguration::parse(read(name).as_bytes())
}

fn at<'a>(configuration: &'a FileConfiguration, path: &str) -> &'a GroupTemplate {
    let (_, group) = configuration
        .groups()
        .find(|(id, _)| configuration.group_path(*id) == path)
        .unwrap_or_else(|| panic!("{path}"));
    group
}

fn target(configuration: &FileConfiguration, selector: usize) -> String {
    let target = configuration.selectors()[selector].target.last().unwrap();
    configuration.group_path(target.group)
}

#[test]
fn invalid_samples_are_refused_at_the_expected_field() {
    for (name, path) in [
        ("bad_extract_variable", "rootGroups[0].subGroups[0].name"),
        ("bad_group_id", "rootGroups[0].name"),
        (
            "bad_query_priority_scheduling_policy",
            "rootGroups[0].subGroups[0].schedulingWeight",
        ),
        ("bad_query_type", "selectors[0].queryType"),
        ("bad_root", "rootGroups[1].name"),
        ("bad_scheduling_weight", "rootGroups[0].schedulingWeight"),
        ("bad_selector", "selectors[3].group"),
        ("bad_soft_memory_limit", "rootGroups[0].softMemoryLimit"),
        ("bad_sub_group", "rootGroups[0].subGroups[1].name"),
        (
            "bad_weighted_scheduling_policy",
            "rootGroups[0].subGroups[1].schedulingWeight",
        ),
        ("unused_field", "rootGroups[0].maxFoo"),
    ] {
        let error = load(&format!("resource_groups_config_{name}.json")).expect_err(name);
        assert_eq!(error.path.as_deref(), Some(path), "{name}: {error}");
    }
}

#[test]
fn main_sample_keeps_values_and_omissions() {
    let configuration = load("resource_groups_config.json").unwrap();
    assert_eq!(configuration.roots().len(), 1);
    assert_eq!(
        configuration.cpu_quota_period().unwrap().millis(),
        3_600_000.0
    );

    let global = at(&configuration, "rootGroups[0]");
    assert_eq!(global.name.as_str(), "global");
    assert_eq!(
        global.soft_memory_limit,
        Some(SoftMemoryLimit::Bytes(1_048_576))
    );
    assert_eq!(global.hard_concurrency_limit, 100);
    assert_eq!(global.effective_max_queued(), 1000);
    assert_eq!(global.scheduling_policy, Some(SchedulingPolicy::Weighted));
    assert_eq!(global.scheduling_weight, None);
    assert_eq!(global.jmx_export, Some(true));
    assert_eq!(global.soft_cpu_limit.unwrap().millis(), 3_600_000.0);
    assert_eq!(global.hard_cpu_limit.unwrap().millis(), 86_400_000.0);
    assert_eq!(global.hard_physical_data_scan_limit, Some(1 << 40));

    let sub = at(&configuration, "rootGroups[0].subGroups[0]");
    assert_eq!(sub.scheduling_weight, Some(5));
    assert_eq!(sub.hard_physical_data_scan_limit, Some(10 << 20));
    assert_eq!(sub.jmx_export, None);

    let plain = at(&configuration, "rootGroups[0].subGroups[1]");
    assert_eq!(plain.name.as_str(), "sub_no_soft_memory_limit");
    assert_eq!(plain.hard_concurrency_limit, 4);
    assert_eq!(plain.soft_concurrency_limit, None);
    assert_eq!(plain.effective_soft_concurrency_limit(), 4);
    assert_eq!(plain.max_queued, None);
    assert_eq!(plain.effective_max_queued(), 0);
    assert_eq!(plain.soft_memory_limit, None);
    assert_eq!(
        plain.effective_soft_memory_limit(),
        SoftMemoryLimit::Fraction(1.0)
    );
}

#[test]
fn former_concurrency_name_and_an_omitted_parent_policy_load() {
    let configuration = load("resource_groups_config_legacy.json").unwrap();
    let global = at(&configuration, "rootGroups[0]");
    assert_eq!(global.hard_concurrency_limit, 42);
    assert_eq!(global.max_queued, Some(99));

    let configuration = load("resource_groups_config_original_auth_user.json").unwrap();
    assert_eq!(at(&configuration, "rootGroups[0]").scheduling_policy, None);
    assert_eq!(
        at(&configuration, "rootGroups[0].subGroups[1]").scheduling_weight,
        Some(5)
    );
    let [original, authenticated] = configuration.selectors() else {
        panic!("two selectors");
    };
    assert!(
        original
            .original_user
            .as_ref()
            .unwrap()
            .is_match("usr-original")
    );
    assert!(original.authenticated_user.is_none());
    assert!(
        authenticated
            .authenticated_user
            .as_ref()
            .unwrap()
            .is_match("usr-auth")
    );
    assert_eq!(target(&configuration, 1), "rootGroups[0].subGroups[1]");
}

#[test]
fn variables_query_types_and_user_groups_load() {
    let configuration = load("resource_groups_config_extract_variable.json").unwrap();
    let selector = &configuration.selectors()[1];
    assert_eq!(
        selector.variables.keys().collect::<Vec<_>>(),
        ["SOURCE", "USER", "cluster", "domain", "region"]
    );
    assert_eq!(
        selector.variables["domain"],
        VariableSource::Capture {
            field: PatternField::User,
            group: 1
        }
    );
    // The unnamed group inside `region` takes number 2.
    assert_eq!(
        selector.variables["cluster"],
        VariableSource::Capture {
            field: PatternField::Source,
            group: 3
        }
    );
    assert_eq!(
        selector.target[1].name.variables().collect::<Vec<_>>(),
        ["domain", "region", "cluster"]
    );
    assert_eq!(target(&configuration, 1), "rootGroups[0].subGroups[1]");

    let configuration = load("resource_groups_config_query_type.json").unwrap();
    assert_eq!(
        configuration
            .selectors()
            .iter()
            .map(|selector| selector.query_type)
            .collect::<Vec<_>>(),
        [
            Some(QueryTypeCondition::Is(QueryType::Select)),
            Some(QueryTypeCondition::Is(QueryType::Explain)),
            Some(QueryTypeCondition::Is(QueryType::Insert)),
            Some(QueryTypeCondition::Is(QueryType::Delete)),
            Some(QueryTypeCondition::Is(QueryType::Describe)),
            Some(QueryTypeCondition::Is(QueryType::DataDefinition)),
            None,
        ]
    );

    let configuration = load("resource_groups_config_user_groups.json").unwrap();
    let selector = &configuration.selectors()[0];
    assert!(selector.user_group.as_ref().unwrap().is_match("groupA"));
    assert_eq!(selector.variables.len(), 2);
}

#[test]
fn documented_example_loads_completely() {
    let configuration = load("resource-groups-example.json").unwrap();
    assert_eq!(configuration.roots().len(), 2);
    assert_eq!(configuration.groups().count(), 10);
    assert_eq!(configuration.selectors().len(), 8);
    assert_eq!(
        configuration
            .physical_data_scan_quota_period()
            .unwrap()
            .millis(),
        3_600_000.0
    );

    let global = at(&configuration, "rootGroups[0]");
    assert_eq!(
        global.soft_memory_limit,
        Some(SoftMemoryLimit::Fraction(0.8))
    );
    assert_eq!(global.hard_physical_data_scan_limit, Some(50 << 40));
    let admin = at(&configuration, "rootGroups[1]");
    assert_eq!(
        admin.scheduling_policy,
        Some(SchedulingPolicy::QueryPriority)
    );

    let selector = &configuration.selectors()[6];
    assert_eq!(selector.client_tags, ["hipri"]);
    assert_eq!(
        selector.variables.keys().collect::<Vec<_>>(),
        ["SOURCE", "USER", "toolname"]
    );
    assert_eq!(
        selector
            .target
            .iter()
            .map(|level| level.name.as_str())
            .collect::<Vec<_>>(),
        ["global", "adhoc", "bi-${toolname}", "${USER}"]
    );
    let source = selector.source.as_ref().unwrap();
    assert_eq!(source.captures("jdbc#red").unwrap().get(1), Some("red"));
    assert_eq!(
        target(&configuration, 6),
        "rootGroups[0].subGroups[1].subGroups[1].subGroups[0]"
    );
    assert_eq!(target(&configuration, 7), {
        "rootGroups[0].subGroups[1].subGroups[0].subGroups[0]"
    });
}

#[test]
fn mistakes_in_the_documented_example_are_located() {
    let example = read("resource-groups-example.json");
    for (from, to, path, reason) in [
        (
            "global.adhoc.bi-${toolname}",
            "global.missing.bi-${toolname}",
            "selectors[6].group",
            "missing",
        ),
        (
            "(?<toolname>.*)",
            "(?<tool>.*)",
            "selectors[6].group",
            "toolname",
        ),
        (
            "jdbc#(?<toolname>.*)",
            "(?=jdbc)jdbc#(?<toolname>.*)",
            "selectors[6].source",
            "Lookahead",
        ),
        (
            "(?<toolname>.*)",
            "(?<toolname>[a-z]*)*",
            "selectors[6].source",
            "empty string",
        ),
    ] {
        assert!(example.contains(from), "{from}");
        let error = FileConfiguration::parse(example.replace(from, to).as_bytes()).unwrap_err();
        assert_eq!(error.path.as_deref(), Some(path), "{to}: {error}");
        assert!(error.reason.contains(reason), "{to}: {error}");
    }
}

fn example() -> Value {
    serde_json::from_str(&read("resource-groups-example.json")).unwrap()
}

#[test]
fn ordered_example_uses_the_first_complete_match() {
    let mut document = example();
    let config = Arc::new(accepted(&document));
    let mut tags = ClientTags::from(["hipri".into(), "finance".into()]);
    let selection = config.select(request(&tags)).unwrap().unwrap();
    assert_eq!(
        selection.path(),
        ["global", "adhoc", "bi-bi.v2", "alice.smith"]
    );
    let tool = selection.parent_context().unwrap();
    let parent = tool.shared_path();
    let path_view = selection.shared_path();
    assert!(parent.is_parent_of(&path_view));
    assert_eq!(parent.segments(), tool.path());
    assert!(std::ptr::eq(
        parent.segments().as_ptr(),
        path_view.segments().as_ptr()
    ));
    let adhoc = tool.parent_context().unwrap();
    let root = adhoc.parent_context().unwrap();
    assert!(root.parent_context().is_none());
    let path = ["global", "adhoc", "bi-bi.v2", "alice.smith"];
    for (level, depth, hard, queued, policy) in [
        (&selection, 4, 3, 10, None),
        (&tool, 3, 10, 100, Some(SchedulingPolicy::WeightedFair)),
        (&adhoc, 2, 50, 1, None),
        (&root, 1, 100, 1000, Some(SchedulingPolicy::Weighted)),
    ] {
        assert_eq!(level.path(), &path[..depth]);
        let settings = level.configure();
        assert_eq!(settings.hard_concurrency_limit, hard);
        assert_eq!(settings.max_queued, Some(queued));
        assert_eq!(settings.scheduling_policy, policy);
        assert_eq!(settings.cpu_quota_period.unwrap().millis(), 3_600_000.);
        assert_eq!(
            settings.physical_data_scan_quota_period.unwrap().millis(),
            3_600_000.
        );
    }
    let global = root.configure();
    assert_eq!(
        global.soft_memory_limit,
        Some(SoftMemoryLimit::Fraction(0.8))
    );
    assert_eq!(global.hard_physical_data_scan_limit, Some(50 << 40));
    assert_eq!(global.jmx_export, Some(true));
    let leaf = selection.configure();
    assert_eq!(leaf.hard_concurrency_limit, 3);
    assert_eq!(leaf.max_queued, Some(10));
    assert!(leaf.jmx_export.is_none() && leaf.hard_physical_data_scan_limit.is_none());
    tags.shift_remove("hipri");
    assert_eq!(
        config.select(request(&tags)).unwrap().unwrap().path(),
        ["global", "adhoc", "other", "alice.smith"]
    );
    document["selectors"].as_array_mut().unwrap().pop();
    assert!(
        Arc::new(accepted(&document))
            .select(request(&tags))
            .unwrap()
            .is_none()
    );
}

#[test]
fn each_identity_and_any_matching_group_can_select_admin() {
    let mut document = example();
    let original = Arc::new(accepted(&document));
    let tags = ClientTags::from(["hipri".into(), "finance".into()]);
    let groups = ["staff".to_owned(), "admin".to_owned()];
    for index in 0..4 {
        let name = format!("rule{index}");
        document["rootGroups"]
            .as_array_mut()
            .unwrap()
            .push(group(&name, json!({})));
        document["selectors"][index]["group"] = json!(name);
    }
    let distinct = Arc::new(accepted(&document));
    for index in 0..4 {
        let input = || {
            let mut input = request(&tags);
            match index {
                0 => input.user = "bob",
                1 => input.original_user = "bob",
                2 => input.authenticated_user = Some("bob"),
                _ => input.groups = &groups,
            }
            input
        };
        assert_eq!(original.select(input()).unwrap().unwrap().path(), ["admin"]);
        assert_eq!(
            distinct.select(input()).unwrap().unwrap().path(),
            [format!("rule{index}")]
        );
    }
}

#[test]
fn pipeline_dispatch_keeps_the_query_type_spelling() {
    let tags = ClientTags::new();
    for (spelling, expected) in [
        ("data_definition", vec!["global", "data_definition"]),
        ("DATA_DEFıNITION", vec!["global", "data_definition"]),
        (
            "DATA_DEﬁNITION",
            vec!["global", "pipeline", "pipeline_alice"],
        ),
    ] {
        let mut document = example();
        document["selectors"][4]["queryType"] = json!(spelling);
        let config = Arc::new(accepted(&document));
        let input = SelectionCriteria {
            user: "alice",
            original_user: "alice",
            authenticated_user: Some("alice"),
            source: Some("pipeline"),
            query_type: Some(QueryType::DataDefinition),
            query_text: "SET SESSION query_priority = 7",
            ..request(&tags)
        };
        assert_eq!(config.select(input).unwrap().unwrap().path(), expected);
    }
}

#[test]
fn captures_from_two_fields_keep_their_own_group_numbers() {
    let config = Arc::new(load("resource_groups_config_extract_variable.json").unwrap());
    let tags = ClientTags::new();
    let input = SelectionCriteria {
        user: "someuser@presto.io",
        source: Some("scheduler.us_east.12"),
        ..request(&tags)
    };
    let selection = config.select(input).unwrap().unwrap();
    assert_eq!(selection.path(), ["global", "presto:us_east:12"]);
    let settings = selection.configure();
    assert_eq!(settings.hard_concurrency_limit, 3);
    assert_eq!(settings.max_queued, Some(4));
    assert_eq!(settings.scheduling_weight, Some(5));
    assert_eq!(
        settings.soft_memory_limit,
        Some(SoftMemoryLimit::Bytes(2 << 20))
    );
    let root = selection.parent_context().unwrap().configure();
    assert_eq!(root.soft_cpu_limit.unwrap().millis(), 3_600_000.);
    assert_eq!(root.hard_cpu_limit.unwrap().millis(), 86_400_000.);
    assert!(root.physical_data_scan_quota_period.is_none());
}
