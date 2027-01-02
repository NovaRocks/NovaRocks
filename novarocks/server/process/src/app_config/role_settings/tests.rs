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

use super::{AT_LEAST_ONE_MILLISECOND, task_duration_ms};

#[test]
fn worker_thread_counts_check_the_resolved_cpu_multiple() {
    use super::task::thread_count;

    assert_eq!(thread_count("2C", 10), Some(20));
    assert_eq!(thread_count("2 C", 10), Some(20));
    assert_eq!(thread_count("2147483647", 10), Some(i32::MAX));
    assert_eq!(thread_count("1073741823C", 2), Some(i32::MAX - 1));
    assert_eq!(thread_count("1073741824C", 2), None);
}

#[test]
fn task_durations_check_the_minimum_before_rounding_and_require_a_local_deadline() {
    for value in [
        "0ms",
        "-1ms",
        "0.999ms",
        "999us",
        "999999ns",
        "1",
        "18446744073709551616ms",
    ] {
        assert_eq!(
            task_duration_ms(value, &AT_LEAST_ONE_MILLISECOND),
            None,
            "{value}"
        );
    }
    for (value, expected) in [
        ("1000000ns", 1),
        ("1000us", 1),
        ("1.5ms", 2),
        ("0.001s", 1),
        ("2m", 120_000),
        ("1h", 3_600_000),
        ("1d", 86_400_000),
    ] {
        assert_eq!(
            task_duration_ms(value, &AT_LEAST_ONE_MILLISECOND),
            Some(expected),
            "{value}"
        );
    }
}

#[test]
fn metadata_queries_follow_the_coordinator_deployment_switch() {
    use crate::launch::tests::prepare_task_config;
    use novarocks_cluster_types::ClusterRole::Coordinator;
    use novarocks_query::sql::session::registry::SessionPropertyRegistry;

    let fixture = tempfile::tempdir().unwrap();
    for (input, expected) in [
        ("", false),
        ("optimizer.optimize-metadata-queries=TrUe\n", true),
    ] {
        let role = prepare_task_config(fixture.path(), Coordinator, input, "").unwrap();
        let baseline = role.config.prepared_session_defaults.unwrap();
        let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
        let (_, _, _, settings, _, _) =
            registry.new_session_sql_state().into_query_attempt_inputs();
        assert_eq!(settings.optimize_metadata_queries, Some(expected));
    }
}

#[test]
fn optimize_top_n_ranking_reaches_the_coordinator_through_either_spelling() {
    use crate::launch::tests::prepare_task_config;
    use novarocks_cluster_types::ClusterRole::Coordinator;
    use novarocks_query::sql::session::registry::SessionPropertyRegistry;

    let fixture = tempfile::tempdir().unwrap();
    for key in [
        "optimizer.optimize-top-n-ranking",
        "optimizer.optimize-top-n-row-number",
    ] {
        let public = format!("{key}=FaLsE\n");
        let role = prepare_task_config(fixture.path(), Coordinator, &public, "").unwrap();
        let baseline = role.config.prepared_session_defaults.unwrap();
        let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
        let (_, _, _, settings, _, _) =
            registry.new_session_sql_state().into_query_attempt_inputs();
        assert_eq!(settings.optimize_top_n_ranking, Some(false), "{key}");
        assert_eq!(settings.skip_redundant_sort, Some(true));
        assert_eq!(settings.distributed_sort, Some(true));
    }
}

/// Inspect the private prepared FE baseline before a statement can override it.
#[test]
fn filtering_semi_join_rewrite_is_a_coordinator_boolean() {
    use crate::deployment_config::{Diagnostic, DiagnosticKind};
    use crate::launch::tests::prepare_task_config;
    use novarocks_cluster_types::ClusterRole::{Coordinator, Worker};
    use novarocks_query::sql::session::registry::SessionPropertyRegistry;

    let fixture = tempfile::tempdir().unwrap();
    let key = "optimizer.rewrite-filtering-semi-join-to-inner-join";
    for (public, enabled) in [(String::new(), true), (format!("{key}=FaLsE\n"), false)] {
        let role = prepare_task_config(fixture.path(), Coordinator, &public, "").unwrap();
        let baseline = role.config.prepared_session_defaults.unwrap();
        let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
        let (_, _, _, settings, _, _) =
            registry.new_session_sql_state().into_query_attempt_inputs();
        assert_eq!(
            settings.rewrite_filtering_semi_join_to_inner_join,
            Some(enabled)
        );
    }
    for (role, text, kind) in [
        (Coordinator, "on", DiagnosticKind::InvalidValue),
        (Worker, "true", DiagnosticKind::WrongBinding),
    ] {
        let public = format!("{key}={text}\n");
        let Err(error) = prepare_task_config(fixture.path(), role, &public, "") else {
            panic!("accepted {public}");
        };
        let diagnostic = error.downcast_ref::<Diagnostic>().unwrap();
        assert_eq!(diagnostic.kind, kind);
        assert_eq!(diagnostic.source.key.as_deref(), Some(key));
    }
}
