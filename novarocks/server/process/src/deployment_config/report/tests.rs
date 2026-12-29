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

use std::path::PathBuf;

use super::*;
use crate::launch::tests::prepare_task_config;

#[test]
fn task_settings_keep_deployment_defaults_local_to_each_role() {
    use novarocks_query::sql::session::registry::{
        SessionPropertyOrigin, SessionPropertyRegistry, SessionPropertyValue,
    };
    let fixture = tempfile::tempdir().unwrap();
    let threads = std::thread::available_parallelism().unwrap().get();
    let fe_cpu = "novarocks.runtime.pipeline-exec-thread-pool-thread-num=3\n";
    for (fe, be, fe_width, be_width, worker_threads) in [
        ("task.concurrency=1\n", "", Some(1), None, threads),
        (
            "",
            "task.concurrency=2\ntask.max-worker-threads=1\n",
            None,
            Some(2),
            1,
        ),
    ] {
        let coordinator = prepare_task_config(
            fixture.path(),
            ClusterRole::Coordinator,
            &format!("{fe}task.max-worker-threads=1\ntask.max-drivers-per-task=1\n"),
            fe_cpu,
        )
        .unwrap();
        assert_eq!(coordinator.config.runtime.actual_exec_threads(), 3);
        let baseline = coordinator.config.prepared_session_defaults.unwrap();
        let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
        let session = registry.new_session_sql_state();
        let settings = session.execution_settings();
        assert_eq!(settings.task_concurrency(), None);
        assert_eq!(settings.max_drivers_per_task(), None);
        assert_eq!(settings.coordinator_task_concurrency(), fe_width);
        for (name, value) in [
            ("task_concurrency", fe_width),
            ("max_drivers_per_task", None),
        ] {
            let property = registry
                .lookup_system(name, SessionPropertyOrigin::Header)
                .unwrap();
            assert_eq!(
                property.default_value(),
                value.map(SessionPropertyValue::Integer).as_ref()
            );
        }
        let worker = prepare_task_config(fixture.path(), ClusterRole::Worker, be, "").unwrap();
        let runtime = worker.config.runtime;
        assert_eq!(runtime.task_concurrency, be_width);
        assert_eq!(runtime.driver_threads, worker_threads);
        assert_eq!(runtime.max_drivers_per_task, i32::MAX);
        let limit = worker
            .report
            .properties
            .iter()
            .find(|row| row.property == "task.max-drivers-per-task")
            .unwrap();
        assert_eq!(limit.runtime, RuntimeState::Effective(i32::MAX.to_string()));
    }
}

fn invalid(content: Option<ContentOrigin>) -> Diagnostic {
    Diagnostic {
        node: "coordinator".to_owned(),
        role: Some(ClusterRole::Coordinator),
        defaulted_coordinator: false,
        source: Source {
            purpose: FilePurpose::Server,
            path: PathBuf::from("/etc/role/config.properties"),
            key: Some("rules.file".to_owned()),
            line: Some(7),
        },
        kind: DiagnosticKind::InvalidValue,
        basis: Some("Invalid rules"),
        content,
    }
}

#[test]
fn display_names_the_property_and_the_place_inside_its_content() {
    let text = invalid(Some(ContentOrigin {
        file: Some(PathBuf::from("/data/rules.json")),
        path: Some("rules[1].pattern".to_owned()),
        line: Some(3),
        column: Some(9),
        reason: "Unmatched closing parenthesis".to_owned(),
    }))
    .to_string();
    assert!(text.contains("config.properties"), "{text}");
    assert!(
        text.contains("property \"rules.file\", line 7: InvalidValue (Invalid rules)"),
        "{text}"
    );
    assert!(
        text.ends_with(
            ": rules[1].pattern line 3 column 9 in \"/data/rules.json\": Unmatched closing parenthesis"
        ),
        "{text}"
    );
}

#[test]
fn display_without_an_inner_file_mentions_only_the_known_place() {
    let text = invalid(Some(ContentOrigin {
        path: Some("rules[1].pattern".to_owned()),
        reason: "Unclosed group".to_owned(),
        ..ContentOrigin::default()
    }))
    .to_string();
    assert!(
        text.ends_with("(Invalid rules): rules[1].pattern: Unclosed group"),
        "{text}"
    );

    let text = invalid(Some(ContentOrigin {
        reason: "Unclosed group".to_owned(),
        ..ContentOrigin::default()
    }))
    .to_string();
    assert!(text.ends_with("(Invalid rules): Unclosed group"), "{text}");
    assert!(invalid(None).to_string().ends_with("(Invalid rules)"));
}
