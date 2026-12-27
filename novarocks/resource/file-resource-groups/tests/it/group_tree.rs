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

use novarocks_file_resource_groups::{SchedulingPolicy, SegmentPart};
use serde_json::{Value, json};

use crate::{accepted, file, group, refused};

fn root(fields: Value) -> Value {
    file(vec![group("a", fields)], vec![])
}

#[test]
fn names_are_one_segment_with_optional_variables() {
    let configuration = accepted(&file(
        vec![
            group("bi-${tool}:${USER}", json!({})),
            group(" é ", json!({})),
        ],
        vec![],
    ));
    let name = &configuration.group(configuration.roots()[0]).name;
    assert_eq!(name.as_str(), "bi-${tool}:${USER}");
    assert_eq!(
        name.parts(),
        [
            SegmentPart::Literal("bi-".into()),
            SegmentPart::Variable("tool".into()),
            SegmentPart::Literal(":".into()),
            SegmentPart::Variable("USER".into()),
        ]
    );
    for (name, reason) in [
        ("", "empty"),
        ("a.b", "dot"),
        ("a$", "only allowed in a variable"),
        ("a{b", "only allowed in a variable"),
        ("a}b", "only allowed in a variable"),
        ("${", "only allowed in a variable"),
        ("${}", "only allowed in a variable"),
        ("${1a}", "only allowed in a variable"),
        ("${a_b}", "only allowed in a variable"),
        ("${${a}}", "only allowed in a variable"),
        ("$${a}", "only allowed in a variable"),
        ("${é}", "only allowed in a variable"),
    ] {
        refused(
            &file(vec![group(name, json!({}))], vec![]),
            "rootGroups[0].name",
            reason,
        );
    }
}

#[test]
fn only_siblings_need_different_names() {
    let child = |name: &str| group(name, json!({}));
    let configuration = accepted(&file(
        vec![
            group(
                "a",
                json!({"subGroups": [child("x"), child("X"), child("a")]}),
            ),
            group("b", json!({"subGroups": [child("x")]})),
        ],
        vec![],
    ));
    let paths: Vec<_> = configuration
        .groups()
        .map(|(id, group)| (configuration.group_path(id), group.name.to_string()))
        .collect();
    assert_eq!(
        paths,
        [
            ("rootGroups[0]", "a"),
            ("rootGroups[0].subGroups[0]", "x"),
            ("rootGroups[0].subGroups[1]", "X"),
            ("rootGroups[0].subGroups[2]", "a"),
            ("rootGroups[1]", "b"),
            ("rootGroups[1].subGroups[0]", "x"),
        ]
        .map(|(path, name)| (path.to_owned(), name.to_owned()))
    );
    refused(
        &file(vec![child("a"), child("b"), child("a")], vec![]),
        "rootGroups[2].name",
        "same rootGroups",
    );
    refused(
        &root(json!({"subGroups": [child("${USER}"), child("${USER}")]})),
        "rootGroups[0].subGroups[1].name",
        "same subGroups",
    );
}

#[test]
fn concurrency_and_queue_limits() {
    let read = |fields: Value| {
        let configuration = accepted(&root(fields));
        let group = configuration.group(configuration.roots()[0]);
        (
            group.hard_concurrency_limit,
            group.effective_soft_concurrency_limit(),
            group.effective_max_queued(),
        )
    };
    assert_eq!(read(json!({"hardConcurrencyLimit": 5})), (5, 5, 0));
    // The former name has no effect, and no range, next to the current one.
    assert_eq!(
        read(json!({"hardConcurrencyLimit": 5, "maxRunning": -7})),
        (5, 5, 0)
    );
    assert_eq!(
        read(json!({"hardConcurrencyLimit": 5, "softConcurrencyLimit": 2, "maxQueued": 9})),
        (5, 2, 9)
    );
    assert_eq!(
        read(json!({"hardConcurrencyLimit": 5, "softConcurrencyLimit": 5})),
        (5, 5, 0)
    );
    assert_eq!(
        read(json!({"hardConcurrencyLimit": 0, "softConcurrencyLimit": 0, "maxQueued": 0})),
        (0, 0, 0)
    );
    for (fields, field, reason) in [
        (
            json!({"hardConcurrencyLimit": -1}),
            "hardConcurrencyLimit",
            "negative",
        ),
        (
            json!({"hardConcurrencyLimit": null, "maxRunning": -1}),
            "maxRunning",
            "negative",
        ),
        (
            json!({"softConcurrencyLimit": -1}),
            "softConcurrencyLimit",
            "negative",
        ),
        (
            json!({"softConcurrencyLimit": 2}),
            "softConcurrencyLimit",
            "hard limit",
        ),
        (json!({"maxQueued": -1}), "maxQueued", "negative"),
    ] {
        refused(&root(fields), &format!("rootGroups[0].{field}"), reason);
    }
}

#[test]
fn policies_ignore_case_and_decide_which_weights_are_allowed() {
    for (text, policy) in [
        ("fair", SchedulingPolicy::Fair),
        ("Weighted", SchedulingPolicy::Weighted),
        ("WEIGHTED_fair", SchedulingPolicy::WeightedFair),
        ("query_priority", SchedulingPolicy::QueryPriority),
    ] {
        let configuration = accepted(&root(json!({"schedulingPolicy": text})));
        let group = configuration.group(configuration.roots()[0]);
        assert_eq!(group.scheduling_policy, Some(policy));
    }
    for text in ["", " fair", "weighted-fair", "legacy"] {
        refused(
            &root(json!({"schedulingPolicy": text})),
            "rootGroups[0].schedulingPolicy",
            "Expected",
        );
    }
    refused(
        &root(json!({"schedulingWeight": -1})),
        "rootGroups[0].schedulingWeight",
        "positive",
    );

    let weighted = group("w", json!({"schedulingWeight": 2}));
    let plain = group("p", json!({}));
    let tree = |policy: Option<&str>, children: &[&Value]| {
        root(json!({"schedulingPolicy": policy, "subGroups": children}))
    };
    for policy in ["weighted", "weighted_fair"] {
        accepted(&tree(Some(policy), &[&weighted]));
        accepted(&tree(Some(policy), &[&plain]));
        accepted(&tree(Some(policy), &[]));
        refused(
            &tree(Some(policy), &[&weighted, &plain]),
            "rootGroups[0].subGroups[1].schedulingWeight",
            "all groups",
        );
    }
    for policy in ["fair", "query_priority"] {
        accepted(&tree(Some(policy), &[&plain]));
        refused(
            &tree(Some(policy), &[&plain, &weighted]),
            "rootGroups[0].subGroups[1].schedulingWeight",
            "parent group",
        );
    }
    accepted(&tree(None, &[&weighted, &plain]));
}

#[test]
fn cumulative_limits_require_their_period_and_a_consistent_pair() {
    let with_periods = |fields: Value| {
        let mut document = file(
            vec![group("a", json!({"subGroups": [group("b", fields)]}))],
            vec![],
        );
        document["cpuQuotaPeriod"] = json!("1h");
        document["physicalDataScanQuotaPeriod"] = json!("1h");
        document
    };
    for fields in [
        json!({}),
        json!({"hardCpuLimit": "0s"}),
        json!({"softCpuLimit": "0ms", "hardCpuLimit": "0h"}),
        json!({"softCpuLimit": "1h", "hardCpuLimit": "60m"}),
        json!({"softCpuLimit": "0.3ms", "hardCpuLimit": "0.4ms"}),
        json!({"hardPhysicalDataScanLimit": "0B"}),
    ] {
        accepted(&with_periods(fields));
    }
    let path = |field: &str| format!("rootGroups[0].subGroups[0].{field}");
    for (soft, hard) in [("0.4ms", "0.3ms"), ("1.0000000000001s", "1s"), ("2h", "1h")] {
        refused(
            &with_periods(json!({"softCpuLimit": soft, "hardCpuLimit": hard})),
            &path("softCpuLimit"),
            "hard limit",
        );
    }
    refused(
        &with_periods(json!({"softCpuLimit": "1h"})),
        &path("softCpuLimit"),
        "hardCpuLimit",
    );
    for (fields, period, field) in [
        (
            json!({"hardCpuLimit": "1h"}),
            "cpuQuotaPeriod",
            "hardCpuLimit",
        ),
        (
            json!({"hardPhysicalDataScanLimit": "1TB"}),
            "physicalDataScanQuotaPeriod",
            "hardPhysicalDataScanLimit",
        ),
    ] {
        let mut document = with_periods(fields);
        document.as_object_mut().unwrap().remove(period);
        refused(&document, &path(field), period);
    }
    let mut document = root(json!({}));
    document["cpuQuotaPeriod"] = json!("1");
    refused(&document, "cpuQuotaPeriod", "duration");
}
