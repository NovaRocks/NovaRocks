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

//! Observe the private preparation result before role assembly, including
//! the shared path prefixes and omitted settings passed to admission.

use serde_json::json;

use super::*;

#[test]
fn configured_limits_and_export_are_local_to_the_actual_group() {
    use novarocks_query_admission::SoftMemoryLimit::{Bytes, Fraction};
    for (value, expected) in [
        (json!("80%"), Fraction(0.8)),
        (json!("80.5%"), Fraction(0.805)),
        (json!("0B"), Bytes(0)),
        (json!("0%"), Fraction(0.0)),
        (json!("24GB"), Bytes(24 << 30)),
        (json!(null), Fraction(1.0)),
    ] {
        let bytes = serde_json::to_vec(&json!({
            "rootGroups":[
                {"name":"active","hardConcurrencyLimit":1,"softMemoryLimit":value,"jmxExport":true},
                {"name":"other","hardConcurrencyLimit":1,"subGroups":[
                    {"name":"unused","hardConcurrencyLimit":1,"jmxExport":true}
                ]}
            ],
            "selectors":[{"group":"active"}]
        }))
        .unwrap();
        let manager = prepare(&bytes).unwrap();
        let settings = select(&*manager, "test")
            .unwrap()
            .unwrap()
            .configure()
            .unwrap();
        assert_eq!(settings.soft_memory_limit, expected);
        assert!(settings.jmx_export);
        let admission = novarocks_query_admission::QueryAdmission::with_manager(
            manager,
            std::task::Waker::wake,
        );
        assert!(admission.exported_groups().is_empty());
    }
}

#[test]
fn cpu_limit_still_requires_a_period() {
    let bytes = br#"{
        "rootGroups":[
            {"name":"first","hardConcurrencyLimit":1,"jmxExport":true},
            {"name":"second","hardConcurrencyLimit":1,"hardCpuLimit":"1s"}
        ],
        "selectors":[{"group":"first"}]
    }"#;
    let Err((kind, error)) = prepare(bytes) else {
        panic!("accepted a CPU limit without cpuQuotaPeriod");
    };
    assert_eq!(kind, DiagnosticKind::InvalidValue);
    assert_eq!(error.path.as_deref(), Some("rootGroups[1].hardCpuLimit"));
    assert!(error.reason.contains("cpuQuotaPeriod"));
}

#[test]
fn omitted_and_explicit_full_limits_are_equivalent() {
    let bytes = br#"{
        "cpuQuotaPeriod":"1h", "physicalDataScanQuotaPeriod":"1h",
        "rootGroups":[
            {"name":"omitted","hardConcurrencyLimit":1},
            {"name":"unset","hardConcurrencyLimit":1,"softCpuLimit":null,
             "hardCpuLimit":null,"hardPhysicalDataScanLimit":null,
             "softMemoryLimit":null,"jmxExport":null},
            {"name":"defaults","hardConcurrencyLimit":1,"softMemoryLimit":"100%","jmxExport":false},
            {"name":"decimal","hardConcurrencyLimit":1,"softMemoryLimit":"100.0%"}
        ],
        "selectors":[{"source":"omitted","group":"omitted"},{"source":"unset","group":"unset"},{"source":"decimal","group":"decimal"},{"group":"defaults"}]
    }"#;
    let manager = prepare(bytes).unwrap();
    for source in ["omitted", "unset", "defaults", "decimal"] {
        let settings = select(&*manager, source)
            .unwrap()
            .unwrap()
            .configure()
            .unwrap();
        assert_eq!(
            settings.soft_memory_limit,
            novarocks_query_admission::SoftMemoryLimit::Fraction(1.0)
        );
        assert!(!settings.jmx_export);
    }
}

fn select(
    manager: &dyn ConfigurationManager,
    source: &str,
) -> Result<Option<Box<dyn SelectedGroup>>, ExpansionFailure> {
    manager.select(SelectionCriteria {
        user: "alice",
        original_user: "alice",
        groups: &[],
        authenticated_user: None,
        source: Some(source),
        client_tags: &Default::default(),
        estimates: Default::default(),
        query_text: "SELECT 1",
        query_type: None,
    })
}

#[test]
fn selection_distinguishes_misses_from_both_expansion_failures() {
    let bytes = br#"{
        "rootGroups":[{"name":"${tool}","hardConcurrencyLimit":1}],
        "selectors":[{"source":"jdbc(?:#(?<tool>.*))?","group":"${tool}"}]
    }"#;
    let manager = prepare(bytes).unwrap();
    assert!(select(&*manager, "other").unwrap().is_none());
    assert!(matches!(
        select(&*manager, "jdbc"),
        Err(ExpansionFailure::MissingCapture)
    ));
    assert!(matches!(
        select(&*manager, "jdbc#"),
        Err(ExpansionFailure::EmptySegment)
    ));
}

#[test]
fn parent_context_shares_segments_and_preserves_the_selected_template() {
    let bytes = br#"{
        "rootGroups":[
            {"name":"global","hardConcurrencyLimit":5,"schedulingPolicy":"weighted",
             "subGroups":[
                {"name":"${USER}","hardConcurrencyLimit":3,"schedulingWeight":2,
                 "schedulingPolicy":"weighted_fair","subGroups":[
                    {"name":"${SOURCE}","hardConcurrencyLimit":1,"softConcurrencyLimit":0,
                     "maxQueued":2,"schedulingWeight":3,"schedulingPolicy":"fair"}
                ]},
                {"name":"alice","hardConcurrencyLimit":0,"schedulingWeight":1,
                 "schedulingPolicy":"query_priority","subGroups":[
                    {"name":"fixed","hardConcurrencyLimit":1}
                ]}
             ]}
        ],
        "selectors":[
            {"source":"fixed","group":"global.alice.fixed"},
            {"group":"global.${USER}.${SOURCE}"}
        ]
    }"#;
    let manager = prepare(bytes).unwrap();
    let leaf = select(&*manager, "a.b").unwrap().unwrap();
    assert_eq!(leaf.path().segments(), ["global", "alice", "a.b"]);
    let settings = leaf.configure().unwrap();
    assert_eq!(settings.hard_concurrency_limit, 1);
    assert_eq!(settings.soft_concurrency_limit, Some(0));
    assert_eq!(settings.max_queued, Some(2));
    assert_eq!(settings.scheduling_weight, Some(3));
    assert_eq!(settings.scheduling_policy, Some(SchedulingPolicy::Fair));

    let parent = leaf.parent_context().unwrap();
    assert!(parent.path().is_parent_of(&leaf.path()));
    assert_eq!(parent.path().segments(), ["global", "alice"]);
    assert_eq!(parent.configure().unwrap().hard_concurrency_limit, 3);
    assert_eq!(
        parent.configure().unwrap().scheduling_policy,
        Some(SchedulingPolicy::WeightedFair)
    );
    let root = parent.parent_context().unwrap();
    assert!(root.path().is_parent_of(&parent.path()));
    assert_eq!(root.path().segments(), ["global"]);
    assert_eq!(
        root.configure().unwrap().scheduling_policy,
        Some(SchedulingPolicy::Weighted)
    );
    assert!(root.parent_context().is_none());

    let fixed = select(&*manager, "fixed").unwrap().unwrap();
    let settings = fixed.configure().unwrap();
    assert_eq!(settings.soft_concurrency_limit, None);
    assert_eq!(settings.max_queued, None);
    assert_eq!(settings.scheduling_weight, None);
    assert_eq!(settings.scheduling_policy, None);
    let other_parent = fixed.parent_context().unwrap();
    assert_eq!(other_parent.path(), parent.path());
    assert_eq!(other_parent.configure().unwrap().hard_concurrency_limit, 0);
    assert_eq!(
        other_parent.configure().unwrap().scheduling_policy,
        Some(SchedulingPolicy::QueryPriority)
    );
}

#[test]
fn range_errors_refer_to_the_bound_template_or_the_global_period() {
    for (field, quota, period, expected) in [
        (
            "hardCpuLimit",
            "1e20ms",
            "1s",
            "rootGroups[0].subGroups[0].hardCpuLimit",
        ),
        ("hardCpuLimit", "1s", "1e20ms", "cpuQuotaPeriod"),
        (
            "hardPhysicalDataScanLimit",
            "1MB",
            "1e20ms",
            "physicalDataScanQuotaPeriod",
        ),
    ] {
        let value = json!({
            "cpuQuotaPeriod":period,"physicalDataScanQuotaPeriod":period,
            "rootGroups":[{"name":"parent","hardConcurrencyLimit":3,
                "subGroups":[{"name":"${USER}","hardConcurrencyLimit":2,(field):quota}]}],
            "selectors":[{"group":"parent.${USER}"}]
        });
        let manager = prepare(&serde_json::to_vec(&value).unwrap()).unwrap();
        let selected = select(&*manager, "test").unwrap().unwrap();
        assert!(selected.parent_context().unwrap().configure().is_ok());
        assert_eq!(
            selected.configure().unwrap_err(),
            AdmissionError::InvalidQuotaDuration {
                file: None,
                field: expected.into(),
            }
        );
    }
}

#[test]
fn file_checks_quota_dependencies_before_converting_durations() {
    for (limits, field) in [
        (
            json!({"hardPhysicalDataScanLimit":"1MB"}),
            "hardPhysicalDataScanLimit",
        ),
        (json!({"softCpuLimit":"1s"}), "softCpuLimit"),
        (
            json!({"softCpuLimit":"0.4ms","hardCpuLimit":"0.3ms"}),
            "softCpuLimit",
        ),
    ] {
        let mut group = limits;
        group["name"] = json!("g");
        group["hardConcurrencyLimit"] = json!(1);
        let bytes = serde_json::to_vec(
            &json!({"cpuQuotaPeriod":"1h","rootGroups":[group],"selectors":[{"group":"g"}]}),
        )
        .unwrap();
        let Err((kind, error)) = prepare(&bytes) else {
            panic!("accepted invalid {field}")
        };
        assert_eq!(kind, DiagnosticKind::InvalidValue);
        assert_eq!(error.path, Some(format!("rootGroups[0].{field}")));
    }
}
