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

use super::super::{ContentOrigin, Source};
use super::*;
use crate::launch::tests::prepare_task_config;

#[test]
fn role_preview_distinguishes_worker_controls_and_inactive_tuning() {
    let fixture = tempfile::tempdir().unwrap();
    let registry = DeclarationRegistry::trino_484().unwrap();
    let public = concat!(
        "task.max-worker-threads=2C\ntask.max-drivers-per-task=3\n",
        "task.min-drivers=1\ntask.min-drivers-per-task=2\n",
        "task.initial-splits-per-node=3\ntask.split-concurrency-adjustment-interval=1000us\n",
    );
    let cores = std::thread::available_parallelism().unwrap().get();
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        let prepared = prepare_task_config(fixture.path(), role, public, "").unwrap();
        let report = EffectiveRole::prepared(&prepared, registry);
        let property = |key: &str| report.properties.iter().find(|row| row.key == key).unwrap();
        for key in [
            "task.min-drivers",
            "task.min-drivers-per-task",
            "task.initial-splits-per-node",
            "task.split-concurrency-adjustment-interval",
        ] {
            let row = property(key);
            assert_eq!(row.status, "accepted-no-effect");
            assert_eq!(row.impact, Some("performance"));
            assert_eq!(row.value.state, "accepted-no-effect");
        }
        let runtime = &prepared.config.runtime;
        assert_eq!(runtime.task_concurrency, None);
        for (key, expected) in [
            ("task.max-worker-threads", (2 * cores).to_string()),
            ("task.max-drivers-per-task", "3".to_owned()),
        ] {
            let row = property(key);
            if role == ClusterRole::Worker {
                assert_eq!(row.value.text.as_ref(), Some(&expected));
            } else {
                assert_eq!(row.status, "accepted-no-effect");
                assert_eq!(row.value.text, None);
            }
        }
        if role == ClusterRole::Worker {
            assert_eq!(runtime.driver_threads, 2 * cores);
            assert_eq!(runtime.max_drivers_per_task, 3);
        } else {
            assert_eq!(runtime.max_drivers_per_task, i32::MAX);
            assert_eq!(runtime.driver_threads, cores);
        }
    }
}

fn unsupported(content: Option<ContentOrigin>) -> Diagnostic {
    Diagnostic {
        node: "coordinator".to_owned(),
        role: Some(ClusterRole::Coordinator),
        defaulted_coordinator: false,
        source: Source {
            purpose: FilePurpose::Plugin,
            path: PathBuf::from("/etc/role/resource-groups.properties"),
            key: Some("resource-groups.config-file".to_owned()),
            line: Some(2),
        },
        kind: DiagnosticKind::Unsupported(Impact::ResourceProtection),
        basis: Some("Selected file"),
        content,
    }
}

fn report(failure: &Diagnostic) -> Value {
    failure_report(
        failure,
        Path::new("/etc/role"),
        DeclarationRegistry::trino_484().unwrap(),
        failure.to_string(),
    )
}

#[test]
fn an_error_inside_selected_content_does_not_suggest_removing_the_property() {
    let plain = unsupported(None);
    assert!(needs_key_removal(&plain));
    let plain = report(&plain);
    assert_eq!(plain["content"], Value::Null);
    assert_eq!(plain["recovery"], "Selected file");

    let failure = unsupported(Some(ContentOrigin {
        file: Some(PathBuf::from("/etc/role/groups.json")),
        path: Some("rootGroups[0].softMemoryLimit".to_owned()),
        reason: "The percentage cannot be greater than 100%".to_owned(),
        ..ContentOrigin::default()
    }));
    assert!(!needs_key_removal(&failure));
    let report = report(&failure);
    assert_eq!(report["file"], "resource-groups.properties");
    assert_eq!(report["line"], 2);
    assert_eq!(
        report["content"],
        json!({
            "file": "groups.json", "path": "rootGroups[0].softMemoryLimit",
            "line": null, "column": null, "reason": "The percentage cannot be greater than 100%",
        })
    );
    assert!(
        report["recovery"]
            .as_str()
            .unwrap()
            .contains("rootGroups[0].softMemoryLimit")
    );
}

#[test]
fn a_private_content_path_is_reported_as_unknown() {
    let failure = unsupported(Some(ContentOrigin {
        line: Some(4),
        column: Some(1),
        reason: "Invalid JSON".to_owned(),
        ..ContentOrigin::default()
    }));
    let report = report(&failure);
    assert_eq!(report["content"]["file"], Value::Null);
    assert_eq!(report["content"]["path"], Value::Null);
    assert_eq!(report["content"]["line"], 4);
    assert_eq!(report["recovery"], "Correct line 4 column 1");
}
