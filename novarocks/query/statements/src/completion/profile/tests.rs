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

use super::{
    ActualMetrics, COMMON_METRICS, DICT_HYDRATED_COLUMNS, DICT_HYDRATED_ROWS, DICT_INPUT_COLUMNS,
    DICT_INPUT_ROWS, DICT_KEPT_COLUMNS, DICT_KEPT_ROWS, DICT_UNSUPPORTED_COLUMNS,
    ProfileTerminalBuilder, UNIQUE_METRICS, collect_actuals_by_plan_node_id,
    collect_actuals_by_plan_node_id_from_profile_trees, collect_actuals_by_plan_node_id_multi,
    collect_distributed_profile_summary_from_profile_trees, collect_per_fragment_actuals,
    collect_per_fragment_profile_summaries, merge_actual_metrics, profile_counter,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination::diagnostics::rollup::{
    RuntimeFilterParticipantTerminalDetails as Details,
    RuntimeFilterParticipantTerminalTelemetryValue as Contribution, TerminalChannel,
    TerminalConsumer,
};
use novarocks_execution::runtime::profile::{ProfileUnit, Profiler, SCAN_SOURCE_ROWS_READ};
use novarocks_execution_types::QueryId;
use novarocks_execution_types::{AttemptId, QueryExecutionId};
use novarocks_execution_types::{
    FinalTaskInfo, FinalTaskInfoKey, OperatorStats, SafeDetail, TaskIdentity, TaskStopVersion,
};
use novarocks_execution_types::{StageId, TaskId};
use novarocks_physical_plan::FragmentId;

fn test_worker_process_id_value(participant_seed: u64) -> WorkerProcessId {
    WorkerProcessId::try_from_bytes([
        0x01,
        0x9c,
        0x98,
        0xa9,
        0x33,
        0x90,
        0x75,
        0x76,
        0x97,
        0x7b,
        0x33,
        0xd1,
        0x88,
        0xad,
        0x1f,
        participant_seed as u8,
    ])
    .expect("fixture process id is a legal UUIDv7")
}

fn fixture_execution_id() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(10, 20), AttemptId::new(1).expect("attempt id"))
        .expect("execution id")
}

/// Apply the contribution for the original worker process.
fn apply_contribution(
    builder: &mut ProfileTerminalBuilder,
    worker_process_seed: u64,
    telemetry: &Contribution,
) -> Result<(), crate::preparation::contract::DistributedQueryError> {
    builder.apply_runtime_filter_contribution(
        fixture_execution_id(),
        test_worker_process_id_value(worker_process_seed),
        telemetry,
    )
}

fn runtime_filter_contribution(
    participant_seed: u64,
    channel_binding_id: u32,
    input_rows: u64,
    output_rows: u64,
) -> Contribution {
    Contribution::Available(Details {
        channels: vec![TerminalChannel {
            channel_binding_id,
            channel_id: participant_seed as u32,
            install_state: "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_INSTALL_STATE_V1_INSTALLED",
            terminal_state: "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_TERMINAL_STATE_V1_COMPLETED",
            latest_published_logical_version: Some(1),
            published_count: 1,
            completed_count: 1,
            unavailable_count: 0,
            cancelled_count: 0,
        }],
        producer_streams: Vec::new(),
        transport_routes: Vec::new(),
        consumers: vec![TerminalConsumer {
            channel_binding_id,
            channel_id: participant_seed as u32,
            consumer_binding_id: channel_binding_id + 100,
            task_key: novarocks_cluster_types::UniqueId::new(
                participant_seed as i64,
                channel_binding_id as i64,
            ),
            latest_delivered_logical_version: Some(1),
            latest_applied_logical_version: Some(1),
            subscription_terminal: "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_COMPLETED",
            row_evaluations: 1,
            input_rows,
            output_rows,
        }],
    })
}

#[test]
fn profile_terminal_builder_projects_participants_in_order_and_sums_effects() {
    let mut builder = ProfileTerminalBuilder::new();
    apply_contribution(&mut builder, 1, &runtime_filter_contribution(1, 11, 40, 10))
        .expect("first participant contribution");
    apply_contribution(&mut builder, 2, &runtime_filter_contribution(2, 22, 60, 20))
        .expect("second participant contribution");

    let profiles = builder.finish().into_profiles();
    assert_eq!(profiles.len(), 2);
    // A participant's filter totals span every fragment it ran, so neither
    // tree names a fragment.
    assert_eq!(profiles[0].fragment_id(), None);
    assert_eq!(profiles[1].fragment_id(), None);
    assert!(
        profiles[0]
            .tree
            .root
            .name
            .starts_with("RuntimeFilterParticipant (process_id=")
    );
    assert!(
        profiles[1]
            .tree
            .root
            .name
            .starts_with("RuntimeFilterParticipant (process_id=")
    );
    assert!(profiles[0].tree.root.children.iter().any(|node| {
        node.name == "RuntimeFilterChannel (channel_binding_id=11, channel_id=1)"
            && node.children.iter().any(|consumer| {
                consumer
                    .name
                    .starts_with("RuntimeFilterConsumer (consumer_binding_id=111,")
            })
    }));

    let trees = profiles
        .into_iter()
        .map(super::FragmentProfileTree::into_tree)
        .collect::<Vec<_>>();
    let apply = super::collect_worker_runtime_filter_apply_from_profile_trees(&trees)
        .expect("row effects produce RuntimeFilterApply");
    assert_eq!((apply.input_rows, apply.output_rows), (100, 30));
}

#[test]
fn profile_terminal_builder_ignores_canonical_empty_contribution() {
    let telemetry = Contribution::Available(Details {
        channels: Vec::new(),
        producer_streams: Vec::new(),
        transport_routes: Vec::new(),
        consumers: Vec::new(),
    });
    let mut builder = ProfileTerminalBuilder::new();

    apply_contribution(&mut builder, 1, &telemetry).expect("empty contribution is valid");

    assert!(builder.finish().into_profiles().is_empty());
}

#[test]
fn profile_terminal_builder_adds_connector_split_assignment_facts() {
    let mut builder = ProfileTerminalBuilder::new();
    builder.apply_split_assignment_profile(SplitSourceProfile {
        manifests_selected: 5,
        manifests_pruned_static: 2,
        manifests_pruned_dynamic: 1,
        files_considered: 7,
        files_pruned: 3,
        files_expanded: 4,
        splits_emitted: 11,
    });

    let profiles = builder.finish().into_profiles();
    assert_eq!(profiles.len(), 1);
    // Split assignment runs on the coordinator, before any fragment, so its
    // counters belong to the query rather than to one fragment.
    assert_eq!(profiles[0].fragment_id(), None);
    assert_eq!(profiles[0].tree.root.name, "CoordinatorSplitAssignment");
    let common = profiles[0]
        .tree
        .root
        .children
        .iter()
        .find(|node| node.name == COMMON_METRICS)
        .expect("common metrics");
    for (name, value) in [
        ("ConnectorManifestsSelected", 5),
        ("ConnectorManifestsPrunedByStaticPredicate", 2),
        ("ConnectorManifestsPrunedByDynamicFilter", 1),
    ] {
        assert_eq!(profile_counter(common, name), value, "{name}");
    }
    assert_eq!(profile_counter(common, "ConnectorFilesConsidered"), 7);
    assert_eq!(profile_counter(common, "ConnectorWholeFilesPruned"), 3);
    assert_eq!(profile_counter(common, "ConnectorFilesExpanded"), 4);
    assert_eq!(profile_counter(common, "ConnectorSplitsEmitted"), 11);
}

#[test]
fn profile_terminal_builder_rejects_cross_participant_i64_overflow() {
    let mut builder = ProfileTerminalBuilder::new();
    apply_contribution(
        &mut builder,
        1,
        &runtime_filter_contribution(1, 11, i64::MAX as u64, 0),
    )
    .expect("maximum profile counter is representable");

    let error = apply_contribution(&mut builder, 2, &runtime_filter_contribution(2, 22, 1, 0))
        .expect_err("cross-participant sum must not saturate or truncate");

    assert!(
        error
            .message()
            .contains("RuntimeFilterInputRows exceeds i64")
    );
    assert_eq!(builder.finish().into_profiles().len(), 1);
}

#[test]
fn worker_runtime_filter_apply_sums_common_metrics_across_fragments() {
    let fragment_one = Profiler::new("fragment-one");
    let fragment_one_common = fragment_one
        .child("WorkerRuntimeFilter (id=1)")
        .child(COMMON_METRICS);
    fragment_one_common.counter_set("RuntimeFilterInputRows", ProfileUnit::Unit, 40);
    fragment_one_common.counter_set("RuntimeFilterOutputRows", ProfileUnit::Unit, 10);
    let fragment_two = Profiler::new("fragment-two");
    let fragment_two_common = fragment_two
        .child("SCAN (plan_node_id=2)")
        .child(COMMON_METRICS);
    fragment_two_common.counter_set("RuntimeFilterInputRows", ProfileUnit::Unit, 60);
    fragment_two_common.counter_set("RuntimeFilterOutputRows", ProfileUnit::Unit, 20);
    let unrelated = fragment_two.child("UniqueMetrics");
    unrelated.counter_set("RuntimeFilterInputRows", ProfileUnit::Unit, 1_000);
    unrelated.counter_set("RuntimeFilterOutputRows", ProfileUnit::Unit, 1_000);

    let apply = super::collect_worker_runtime_filter_apply_from_profile_trees(&[
        fragment_one.to_tree(),
        fragment_two.to_tree(),
    ])
    .expect("runtime filter counters must produce a summary");
    assert_eq!(apply.input_rows, 100);
    assert_eq!(apply.output_rows, 30);
    assert_eq!(
        apply.to_string(),
        "RuntimeFilterApply: input_rows=100 output_rows=30"
    );
}

#[test]
fn worker_runtime_filter_apply_uses_counter_presence_for_empty_input() {
    let configured = Profiler::new("configured");
    let common = configured
        .child("SCAN (plan_node_id=2)")
        .child(COMMON_METRICS);
    common.counter_set("RuntimeFilterInputRows", ProfileUnit::Unit, 0);
    common.counter_set("RuntimeFilterOutputRows", ProfileUnit::Unit, 0);

    let apply =
        super::collect_worker_runtime_filter_apply_from_profile_trees(&[configured.to_tree()])
            .expect("present zero-valued counters still identify a configured apply point");
    assert_eq!((apply.input_rows, apply.output_rows), (0, 0));

    let absent = Profiler::new("absent");
    assert!(
        super::collect_worker_runtime_filter_apply_from_profile_trees(&[absent.to_tree()])
            .is_none()
    );
}

#[test]
fn scan_conjunct_apply_sums_common_metrics_across_fragments() {
    let fragment_one = Profiler::new("fragment-one");
    let common_one = fragment_one
        .child("SCAN (plan_node_id=1)")
        .child(COMMON_METRICS);
    common_one.counter_set("ScanConjunctInputRows", ProfileUnit::Unit, 40);
    common_one.counter_set("ScanConjunctOutputRows", ProfileUnit::Unit, 10);

    let fragment_two = Profiler::new("fragment-two");
    let common_two = fragment_two
        .child("SCAN (plan_node_id=2)")
        .child(COMMON_METRICS);
    common_two.counter_set("ScanConjunctInputRows", ProfileUnit::Unit, 60);
    common_two.counter_set("ScanConjunctOutputRows", ProfileUnit::Unit, 20);
    let unrelated = fragment_two.child(UNIQUE_METRICS);
    unrelated.counter_set("ScanConjunctInputRows", ProfileUnit::Unit, 1_000);
    unrelated.counter_set("ScanConjunctOutputRows", ProfileUnit::Unit, 1_000);

    let apply = super::collect_scan_conjunct_apply_from_profile_trees(&[
        fragment_one.to_tree(),
        fragment_two.to_tree(),
    ])
    .expect("scan-conjunct counters must produce a summary");
    assert_eq!((apply.input_rows, apply.output_rows), (100, 30));
    assert_eq!(
        apply.to_string(),
        "ScanConjunctApply: input_rows=100 output_rows=30"
    );
}

fn add_operator_metrics(
    parent: &Profiler,
    name: &str,
    output_rows: i64,
    total_time_ns: i64,
    peak_mem_bytes: i64,
) {
    let common = parent.child(name).child(COMMON_METRICS);
    common.counter_set("PullRowNum", ProfileUnit::Unit, output_rows);
    common.counter_set("OperatorExecutionTime", ProfileUnit::TimeNs, total_time_ns);
    common.counter_set(
        "OperatorPeakMemoryUsage",
        ProfileUnit::Bytes,
        peak_mem_bytes,
    );
}

fn add_dictionary_metrics(
    parent: &Profiler,
    name: &str,
    input_rows: i64,
    input_columns: i64,
    kept_rows: i64,
    kept_columns: i64,
    hydrated_rows: i64,
    hydrated_columns: i64,
    unsupported_columns: i64,
) {
    let unique = parent.child(name).child(UNIQUE_METRICS);
    unique.counter_set(DICT_INPUT_ROWS, ProfileUnit::Unit, input_rows);
    unique.counter_set(DICT_INPUT_COLUMNS, ProfileUnit::Unit, input_columns);
    unique.counter_set(DICT_KEPT_ROWS, ProfileUnit::Unit, kept_rows);
    unique.counter_set(DICT_KEPT_COLUMNS, ProfileUnit::Unit, kept_columns);
    unique.counter_set(DICT_HYDRATED_ROWS, ProfileUnit::Unit, hydrated_rows);
    unique.counter_set(DICT_HYDRATED_COLUMNS, ProfileUnit::Unit, hydrated_columns);
    unique.counter_set(
        DICT_UNSUPPORTED_COLUMNS,
        ProfileUnit::Unit,
        unsupported_columns,
    );
}

#[test]
fn collect_actuals_reads_dictionary_unique_metrics() {
    let profiler = Profiler::new("query");
    let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
    add_operator_metrics(&driver, "SCAN (plan_node_id=2)", 10, 5, 64);
    add_dictionary_metrics(&driver, "SCAN (plan_node_id=2)", 100, 3, 80, 2, 20, 1, 4);

    let actuals = collect_actuals_by_plan_node_id(&profiler);
    let metrics = actuals.get(&2).expect("node 2 metrics");

    assert_eq!(metrics.output_rows, 10);
    assert_eq!(metrics.dict_input_rows, 100);
    assert_eq!(metrics.dict_input_columns, 3);
    assert_eq!(metrics.dict_kept_rows, 80);
    assert_eq!(metrics.dict_kept_columns, 2);
    assert_eq!(metrics.dict_hydrated_rows, 20);
    assert_eq!(metrics.dict_hydrated_columns, 1);
    assert_eq!(metrics.dict_unsupported_columns, 4);
}

#[test]
fn collect_actuals_reads_dictionary_unique_metrics_from_tree() {
    let profiler = Profiler::new("query");
    let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
    add_operator_metrics(&driver, "SCAN (plan_node_id=2)", 10, 5, 64);
    add_dictionary_metrics(&driver, "SCAN (plan_node_id=2)", 101, 4, 81, 3, 21, 2, 5);
    let tree = novarocks_execution::runtime::profile::merge_pipeline_profiles(&profiler).to_tree();

    let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);
    let metrics = actuals.get(&2).expect("node 2 metrics");

    assert_eq!(metrics.output_rows, 10);
    assert_eq!(metrics.dict_input_rows, 101);
    assert_eq!(metrics.dict_input_columns, 4);
    assert_eq!(metrics.dict_kept_rows, 81);
    assert_eq!(metrics.dict_kept_columns, 3);
    assert_eq!(metrics.dict_hydrated_rows, 21);
    assert_eq!(metrics.dict_hydrated_columns, 2);
    assert_eq!(metrics.dict_unsupported_columns, 5);
}

#[test]
fn collect_actuals_skips_the_anonymous_plan_node_sentinel() {
    let profiler = Profiler::new("query");
    let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
    add_operator_metrics(&driver, "SCAN (plan_node_id=2)", 10, 5, 64);
    // The result-buffer sink is a runtime bridge with no plan node, and a
    // scan whose op template carries no node id names itself the same way.
    add_operator_metrics(&driver, "RESULT_BUFFER_SINK (plan_node_id=-1)", 10, 3, 32);
    let tree = novarocks_execution::runtime::profile::merge_pipeline_profiles(&profiler).to_tree();

    let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);

    assert!(
        actuals.contains_key(&2),
        "real plan nodes stay collected: {:?}",
        actuals.keys().collect::<Vec<_>>()
    );
    assert!(
        !actuals.contains_key(&-1),
        "the anonymous sentinel must not be reported as plan node -1, which \
         EXPLAIN ANALYZE operator facts reject outright"
    );
}

#[test]
fn merge_actual_metrics_sums_dictionary_counters() {
    let mut actuals = std::collections::HashMap::new();
    merge_actual_metrics(
        &mut actuals,
        7,
        ActualMetrics {
            dict_input_rows: 100,
            dict_input_columns: 3,
            dict_kept_rows: 90,
            dict_kept_columns: 2,
            dict_hydrated_rows: 10,
            dict_hydrated_columns: 1,
            dict_unsupported_columns: 4,
            ..ActualMetrics::default()
        },
    );
    merge_actual_metrics(
        &mut actuals,
        7,
        ActualMetrics {
            dict_input_rows: 200,
            dict_input_columns: 5,
            dict_kept_rows: 180,
            dict_kept_columns: 4,
            dict_hydrated_rows: 20,
            dict_hydrated_columns: 2,
            dict_unsupported_columns: 6,
            ..ActualMetrics::default()
        },
    );

    let metrics = actuals.get(&7).expect("node 7 metrics");
    assert_eq!(metrics.dict_input_rows, 300);
    assert_eq!(metrics.dict_input_columns, 8);
    assert_eq!(metrics.dict_kept_rows, 270);
    assert_eq!(metrics.dict_kept_columns, 6);
    assert_eq!(metrics.dict_hydrated_rows, 30);
    assert_eq!(metrics.dict_hydrated_columns, 3);
    assert_eq!(metrics.dict_unsupported_columns, 10);
}

#[test]
fn collects_single_operator_profile() {
    let profiler = Profiler::new("query");
    let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
    add_operator_metrics(&driver, "SCAN (plan_node_id=2)", 10, 5, 64);

    let actuals = collect_actuals_by_plan_node_id(&profiler);

    assert_eq!(
        actuals.get(&2).copied(),
        Some(ActualMetrics {
            output_rows: 10,
            total_time_ns: 5,
            peak_mem_bytes: Some(64),
            total_time_max_ns: 5,
            total_time_min_ns: 5,
            ..ActualMetrics::default()
        })
    );
}

#[test]
fn merges_driver_instances_before_collecting() {
    let profiler = Profiler::new("query");
    let pipeline = profiler.child("Pipeline (id=0)");
    let driver0 = pipeline.child("Driver (id=0)");
    add_operator_metrics(&driver0, "SCAN (plan_node_id=2)", 10, 5, 64);
    let driver1 = pipeline.child("Driver (id=1)");
    add_operator_metrics(&driver1, "SCAN (plan_node_id=2)", 20, 5, 32);

    let actuals = collect_actuals_by_plan_node_id(&profiler);

    assert_eq!(
        actuals.get(&2).copied(),
        Some(ActualMetrics {
            output_rows: 30,
            total_time_ns: 5,
            peak_mem_bytes: Some(64),
            total_time_max_ns: 5,
            total_time_min_ns: 5,
            ..ActualMetrics::default()
        })
    );
}

#[test]
fn preserves_operator_total_time_minmax_after_driver_merge() {
    let profiler = Profiler::new("query");
    let pipeline = profiler.child("Pipeline (id=0)");
    let driver0 = pipeline.child("Driver (id=0)");
    add_operator_metrics(&driver0, "HASH JOIN (plan_node_id=9)", 10, 10, 64);
    let common0 = driver0
        .child("HASH JOIN (plan_node_id=9)")
        .child("CommonMetrics");
    common0.add_timer("BuildHashTableTime").set(2);
    common0.add_timer("SearchHashTableTime").set(4);
    common0.add_timer("OutputBuildColumnTime").set(2);
    common0.add_timer("OutputProbeColumnTime").set(4);

    let driver1 = pipeline.child("Driver (id=1)");
    add_operator_metrics(&driver1, "HASH JOIN (plan_node_id=9)", 20, 30, 32);
    let common1 = driver1
        .child("HASH JOIN (plan_node_id=9)")
        .child("CommonMetrics");
    common1.add_timer("BuildHashTableTime").set(6);
    common1.add_timer("SearchHashTableTime").set(8);
    common1.add_timer("OutputBuildColumnTime").set(6);
    common1.add_timer("OutputProbeColumnTime").set(8);

    let actuals = collect_actuals_by_plan_node_id(&profiler);

    assert_eq!(
        actuals.get(&9).copied(),
        Some(ActualMetrics {
            output_rows: 30,
            total_time_ns: 20,
            peak_mem_bytes: Some(64),
            total_time_max_ns: 30,
            total_time_min_ns: 10,
            build_ht_ns: 4,
            search_ns: 6,
            out_build_ns: 4,
            out_probe_ns: 6,
            ..ActualMetrics::default()
        })
    );
}

#[test]
fn collects_runtime_operator_id_names_before_fe_normalization() {
    let profiler = Profiler::new("query");
    let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
    add_operator_metrics(&driver, "AGGREGATE (id=3)", 1, 12_000, 128);

    let actuals = collect_actuals_by_plan_node_id(&profiler);

    assert_eq!(
        actuals.get(&3).copied(),
        Some(ActualMetrics {
            output_rows: 1,
            total_time_ns: 12_000,
            peak_mem_bytes: Some(128),
            total_time_max_ns: 12_000,
            total_time_min_ns: 12_000,
            ..ActualMetrics::default()
        })
    );
}

#[test]
fn merges_profiles_across_fragments() {
    let scan_fragment = Profiler::new("fragment-0");
    let scan_driver = scan_fragment
        .child("Pipeline (id=0)")
        .child("Driver (id=0)");
    add_operator_metrics(&scan_driver, "SCAN (plan_node_id=2)", 100, 20, 256);

    let agg_fragment = Profiler::new("fragment-1");
    let agg_driver = agg_fragment.child("Pipeline (id=0)").child("Driver (id=0)");
    add_operator_metrics(&agg_driver, "AGGREGATE (plan_node_id=5)", 1, 30, 512);

    let actuals = collect_actuals_by_plan_node_id_multi(&[scan_fragment, agg_fragment]);

    assert_eq!(
        actuals.get(&2).copied(),
        Some(ActualMetrics {
            output_rows: 100,
            total_time_ns: 20,
            peak_mem_bytes: Some(256),
            total_time_max_ns: 20,
            total_time_min_ns: 20,
            ..ActualMetrics::default()
        })
    );
    assert_eq!(
        actuals.get(&5).copied(),
        Some(ActualMetrics {
            output_rows: 1,
            total_time_ns: 30,
            peak_mem_bytes: Some(512),
            total_time_max_ns: 30,
            total_time_min_ns: 30,
            ..ActualMetrics::default()
        })
    );
}

#[test]
fn collects_actuals_from_profile_trees_after_pipeline_merge() {
    let profiler = Profiler::new("query");
    let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
    add_operator_metrics(&driver, "HASH JOIN (plan_node_id=4)", 8, 900_000, 4096);
    let tree = novarocks_execution::runtime::profile::merge_pipeline_profiles(&profiler).to_tree();

    let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);

    assert_eq!(
        actuals.get(&4).copied(),
        Some(ActualMetrics {
            output_rows: 8,
            total_time_ns: 900_000,
            peak_mem_bytes: Some(4096),
            total_time_max_ns: 900_000,
            total_time_min_ns: 900_000,
            ..ActualMetrics::default()
        })
    );
}

#[test]
fn collects_actuals_from_profile_trees() {
    let profiler = Profiler::new("query");
    let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
    add_operator_metrics(&driver, "HASH JOIN (plan_node_id=4)", 8, 900_000, 4096);
    let tree = novarocks_execution::runtime::profile::merge_pipeline_profiles(&profiler).to_tree();

    let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);

    assert_eq!(
        actuals.get(&4).copied(),
        Some(ActualMetrics {
            output_rows: 8,
            total_time_ns: 900_000,
            peak_mem_bytes: Some(4096),
            total_time_max_ns: 900_000,
            total_time_min_ns: 900_000,
            ..ActualMetrics::default()
        })
    );
}

#[test]
fn summarizes_distributed_profile_attribution_from_trees() {
    let profiler = Profiler::new("fragment");
    profiler.counter_set("TaskWallTime", ProfileUnit::TimeNs, 20_000);
    let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
    driver.counter_set("DriverTotalTime", ProfileUnit::TimeNs, 10_000);
    driver.counter_set("OperatorBlockedTime", ProfileUnit::TimeNs, 4_500);
    driver.counter_set("OperatorCpuTime", ProfileUnit::TimeNs, 3_500);
    driver.counter_set("DriverInputEmptyTime", ProfileUnit::TimeNs, 2_000);
    driver.counter_set("DriverOutputFullTime", ProfileUnit::TimeNs, 1_500);
    driver.counter_set("DriverDependencyWaitTime", ProfileUnit::TimeNs, 1_000);
    add_operator_metrics(&driver, "EXCHANGE_SOURCE (plan_node_id=2)", 8, 3_000, 512);
    let exchange_unique = driver
        .child("EXCHANGE_SOURCE (plan_node_id=2)")
        .child("UniqueMetrics");
    exchange_unique.counter_set("WaitTime", ProfileUnit::TimeNs, 700);
    exchange_unique.counter_set("ReceiverProcessTotalTime", ProfileUnit::TimeNs, 300);
    add_operator_metrics(&driver, "DATA_STREAM_SINK (plan_node_id=3)", 8, 2_000, 256);
    let sink_unique = driver
        .child("DATA_STREAM_SINK (plan_node_id=3)")
        .child("UniqueMetrics");
    sink_unique.counter_set("NetworkTime", ProfileUnit::TimeNs, 900);
    let scan_unique = driver.child("SCAN (plan_node_id=4)").child("UniqueMetrics");
    scan_unique.counter_set("IOTaskExecTime", ProfileUnit::TimeNs, 1_100);

    let summary = collect_distributed_profile_summary_from_profile_trees(&[profiler.to_tree()]);

    assert_eq!(summary.task_count, 1);
    assert_eq!(summary.task_wall_max_ns, 20_000);
    assert_eq!(summary.task_wall_sum_ns, 20_000);
    assert_eq!(summary.driver_total_time_ns, 10_000);
    assert_eq!(summary.operator_active_time_ns, 5_000);
    assert_eq!(summary.operator_blocked_time_ns, 4_500);
    assert_eq!(summary.operator_cpu_time_ns, 3_500);
    assert_eq!(summary.source_wait_time_ns, 2_000);
    assert_eq!(summary.sink_wait_time_ns, 1_500);
    assert_eq!(summary.dependency_wait_time_ns, 1_000);
    assert_eq!(summary.exchange_wait_time_ns, 700);
    assert_eq!(summary.exchange_process_time_ns, 300);
    assert_eq!(summary.network_time_ns, 900);
    assert_eq!(summary.scan_io_time_ns, 1_100);
}

#[test]
fn sums_named_profile_counters_from_trees() {
    let make_tree = |files_pruned: i64, unsupported: i64| {
        let profiler = Profiler::new("fragment");
        let common = profiler
            .child("Pipeline (id=0)")
            .child("Driver (id=0)")
            .child("SCAN (plan_node_id=1)")
            .child("CommonMetrics");
        common.counter_set(
            "IcebergRuntimeFilePruning/FilesPruned",
            ProfileUnit::Unit,
            files_pruned,
        );
        common.counter_set(
            "IcebergRuntimeFilePruning/Unsupported",
            ProfileUnit::Unit,
            unsupported,
        );
        profiler.to_tree()
    };
    let names = [
        "IcebergRuntimeFilePruning/FilesPruned",
        "IcebergRuntimeFilePruning/Unsupported",
    ];

    let sums = super::sum_profile_counters_by_name_from_profile_trees(
        &[make_tree(1, 0), make_tree(2, 3)],
        &names,
    );

    assert_eq!(sums["IcebergRuntimeFilePruning/FilesPruned"], 3);
    assert_eq!(sums["IcebergRuntimeFilePruning/Unsupported"], 3);
}

#[test]
fn sums_connector_page_index_counters_across_trees_saturating() {
    let make_tree = |attempts: i64, fallbacks: i64, considered: i64, pruned: i64| {
        let profiler = Profiler::new("fragment");
        let common = profiler
            .child("Pipeline (id=0)")
            .child("Driver (id=0)")
            .child("SCAN (plan_node_id=1)")
            .child("CommonMetrics");
        common.counter_set(
            "ConnectorFilePageIndexAttempts",
            ProfileUnit::Unit,
            attempts,
        );
        common.counter_set(
            "ConnectorFilePageIndexFallbacks",
            ProfileUnit::Unit,
            fallbacks,
        );
        common.counter_set(
            "ConnectorFilePageIndexRowsConsidered",
            ProfileUnit::Unit,
            considered,
        );
        common.counter_set(
            "ConnectorFilePageIndexRowsPruned",
            ProfileUnit::Unit,
            pruned,
        );
        profiler.to_tree()
    };
    let names = [
        "ConnectorFilePageIndexAttempts",
        "ConnectorFilePageIndexFallbacks",
        "ConnectorFilePageIndexRowsConsidered",
        "ConnectorFilePageIndexRowsPruned",
    ];

    let sums = super::sum_profile_counters_by_name_from_profile_trees(
        &[make_tree(i64::MAX, 1, 40, 25), make_tree(1, 2, 60, 35)],
        &names,
    );

    assert_eq!(sums["ConnectorFilePageIndexAttempts"], i64::MAX);
    assert_eq!(sums["ConnectorFilePageIndexFallbacks"], 3);
    assert_eq!(sums["ConnectorFilePageIndexRowsConsidered"], 100);
    assert_eq!(sums["ConnectorFilePageIndexRowsPruned"], 60);
}

#[test]
fn collects_phase_timers_and_minmax_from_tree() {
    let profiler = Profiler::new("Fragment");
    let op = profiler.child("HASH JOIN (plan_node_id=9)");
    let common = op.child("CommonMetrics");
    common.add_counter("PullRowNum", ProfileUnit::Unit).set(100);
    let total = common.add_timer("OperatorExecutionTime");
    total.set(44_000);
    total.set_min(43_000);
    total.set_max(46_000);
    common
        .add_counter("OperatorPeakMemoryUsage", ProfileUnit::Bytes)
        .set(640);
    common.add_timer("BuildHashTableTime").set(0);
    common.add_timer("SearchHashTableTime").set(20_000);
    common.add_timer("OutputBuildColumnTime").set(6_000);
    common.add_timer("OutputProbeColumnTime").set(9_000);

    let tree = profiler.to_tree();
    let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);
    let m = actuals.get(&9).expect("node 9 metrics");
    assert_eq!(m.output_rows, 100);
    assert_eq!(m.total_time_ns, 44_000);
    assert_eq!(m.total_time_max_ns, 46_000);
    assert_eq!(m.total_time_min_ns, 43_000);
    assert_eq!(m.search_ns, 20_000);
    assert_eq!(m.out_build_ns, 6_000);
    assert_eq!(m.out_probe_ns, 9_000);
    assert_eq!(m.build_ht_ns, 0);
}

#[test]
fn collects_per_fragment_metrics_with_reused_plan_node_ids() {
    // Both fragments have root node 9 and scan node 4. Only the two
    // instances explicitly attributed to fragment A may be merged.
    use super::FragmentProfileTree;

    let a_id = FragmentId::new(0);
    let b_id = FragmentId::new(1);
    let make_a = |active: i64, blocked: i64| {
        let p = Profiler::new("execute_fragment (plan_node_id=9)");
        let pipeline = p.child("Pipeline (id=0)");
        pipeline.counter_set("DriverTotalTime", ProfileUnit::TimeNs, 1);
        let driver = pipeline.child("Driver (id=0)");
        driver.counter_set("OperatorBlockedTime", ProfileUnit::TimeNs, blocked);
        add_operator_metrics(&driver, "HASH JOIN (plan_node_id=9)", 1, active, 0);
        add_operator_metrics(&driver, "SCAN (plan_node_id=4)", 1, 0, 0);
        p.to_tree()
    };
    let make_b = || {
        let p = Profiler::new("execute_fragment (plan_node_id=9)");
        let pipeline = p.child("Pipeline (id=0)");
        pipeline.counter_set("DriverTotalTime", ProfileUnit::TimeNs, 1);
        let driver = pipeline.child("Driver (id=0)");
        driver.counter_set("OperatorBlockedTime", ProfileUnit::TimeNs, 300);
        add_operator_metrics(&driver, "SCAN (plan_node_id=4)", 7, 5_000, 0);
        p.to_tree()
    };

    let trees = [
        FragmentProfileTree::for_fragment(a_id, make_a(10_000, 100)),
        FragmentProfileTree::for_fragment(a_id, make_a(20_000, 200)),
        FragmentProfileTree::for_fragment(b_id, make_b()),
    ];
    let by_fragment = collect_per_fragment_profile_summaries(&trees);
    assert_eq!(by_fragment.len(), 2);
    let a = &by_fragment[&a_id];
    assert_eq!(a.task_count, 2);
    assert_eq!(a.operator_active_time_ns, 30_000);
    assert_eq!(a.operator_blocked_time_ns, 300);
    let b = &by_fragment[&b_id];
    assert_eq!(b.task_count, 1);
    assert_eq!(b.operator_active_time_ns, 5_000);
    assert_eq!(b.operator_blocked_time_ns, 300);
    let actuals = collect_per_fragment_actuals(&trees);
    assert_eq!(actuals[&a_id][&4].output_rows, 2);
    assert_eq!(actuals[&b_id][&4].output_rows, 7);
}

#[test]
fn missing_final_info_retains_exact_task_without_fabricating_operator_metrics() {
    let identity = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(31, 41), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(2).unwrap(),
        TaskId::new(4).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let mut builder = ProfileTerminalBuilder::new();
    builder.apply_missing_task_information(identity, FragmentId::new(7));
    let profiles = builder.finish().into_profiles();
    assert_eq!(profiles.len(), 1);
    assert_eq!(profiles[0].fragment_id(), Some(FragmentId::new(7)));
    assert_eq!(profiles[0].tree.root.name, "Task (stage=2 task=4)");
    let common = &profiles[0].tree.root.children[0];
    assert_eq!(common.name, COMMON_METRICS);
    assert_eq!(common.counters.len(), 1);
    assert_eq!(common.counters[0].name, "FinalTaskInfoUnavailable");
    assert_eq!(common.counters[0].value, 1);
    assert!(common.children.is_empty());
    assert!(!profiles[0].has_runtime_statistics());
    assert!(collect_per_fragment_profile_summaries(&profiles).is_empty());
    assert_eq!(
        collect_distributed_profile_summary_from_profile_trees(&[profiles[0].tree.clone()])
            .task_count,
        0
    );
    assert!(
        collect_actuals_by_plan_node_id_from_profile_trees(&[profiles[0].tree.clone()]).is_empty()
    );
}

fn finished_task_info(stage: u32, task: u32, operators: Vec<OperatorStats>) -> FinalTaskInfo {
    let identity = TaskIdentity::new(
        QueryExecutionId::new(
            QueryId::new(31, 41),
            AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("execution id"),
        StageId::new(stage).expect("nonzero stage"),
        TaskId::new(task).expect("nonzero task"),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let key = FinalTaskInfoKey::new(identity, TaskStopVersion::FIRST);
    FinalTaskInfo::new(key, operators, false)
}

fn scan_operator(cache: Option<i64>, external: Option<i64>) -> OperatorStats {
    use novarocks_execution_types::OperatorCounter;

    let counters = [
        ("bytesReadFromCache", cache),
        ("bytesReadExternally", external),
    ]
    .into_iter()
    .filter_map(|(name, value)| Some(OperatorCounter::new(SafeDetail::new(name).unwrap(), value?)))
    .collect();
    OperatorStats::new(3, SafeDetail::new("scan").unwrap()).with_counters(counters)
}

#[test]
fn scan_bytes_count_each_final_task_once_within_its_fragment() {
    use novarocks_execution_types::OperatorCounter;

    let mut builder = ProfileTerminalBuilder::new();
    for (stage, task, cache, external) in [(7, 1, 2, 11), (7, 2, 5, 3), (8, 1, 0, 0)] {
        let other = OperatorStats::new(3, SafeDetail::new("sink").unwrap()).with_counters(vec![
            OperatorCounter::new(SafeDetail::new("bytesReadFromCache").unwrap(), 100),
        ]);
        let info = finished_task_info(
            stage,
            task,
            vec![scan_operator(Some(cache), Some(external)), other],
        );
        for _ in 0..2 {
            builder
                .apply_task_operator_stats(&info, FragmentId::new(stage))
                .unwrap();
        }
    }
    let (_, inputs) = builder.finish_analysis();
    let first = &inputs[&(FragmentId::new(7), 3)];
    let second = &inputs[&(FragmentId::new(8), 3)];
    assert_eq!((first.from_cache, first.external), (Some(7), Some(14)));
    assert_eq!((second.from_cache, second.external), (Some(0), Some(0)));
}

#[test]
fn scan_bytes_require_all_tasks_and_keep_each_counter_independent() {
    let fragment = FragmentId::new(7);
    let complete = finished_task_info(2, 2, vec![scan_operator(Some(3), Some(8))]);
    let other = finished_task_info(2, 1, vec![]);
    for (first, expected) in [
        (None, (None, None)),
        (Some(other.clone()), (None, None)),
        (
            Some(finished_task_info(
                2,
                1,
                vec![scan_operator(None, Some(7)).with_counters_truncated()],
            )),
            (None, Some(15)),
        ),
        (
            Some(finished_task_info(2, 1, vec![scan_operator(Some(4), None)])),
            (Some(7), None),
        ),
        (
            Some(finished_task_info(
                2,
                1,
                vec![scan_operator(Some(0), Some(i64::MAX))],
            )),
            (Some(3), None),
        ),
    ] {
        let mut builder = ProfileTerminalBuilder::new();
        if let Some(info) = first {
            builder.apply_task_operator_stats(&info, fragment).unwrap();
        } else {
            builder.apply_missing_task_information(other.key().identity(), fragment);
        }
        builder
            .apply_task_operator_stats(&complete, fragment)
            .unwrap();
        let (_, inputs) = builder.finish_analysis();
        let bytes = &inputs[&(fragment, 3)];
        assert_eq!((bytes.from_cache, bytes.external), expected);
    }
}

fn lane_operator(name: &str, rows: &[u64]) -> OperatorStats {
    let inputs = rows
        .iter()
        .copied()
        .map(super::LaneInputStats::single)
        .reduce(super::LaneInputStats::merge)
        .unwrap();
    OperatorStats::new(3, SafeDetail::truncating(name)).with_lane_inputs(inputs)
}

#[test]
fn lane_inputs_merge_instances_across_distinct_tasks_and_ignore_final_rereads() {
    use super::SqlExplainLaneInput;
    let fragment = FragmentId::new(7);
    let mut builder = ProfileTerminalBuilder::new();
    for (task, rows, width) in [(4, [6, 0, 0, 0], 1), (5, [2, 0, 3, 1], 3)] {
        let info = finished_task_info(
            2,
            task,
            vec![
                lane_operator("sort", &rows),
                lane_operator("sink", &rows[..width]),
                lane_operator("empty", &[0, 0]),
                OperatorStats::new(3, SafeDetail::truncating("source"))
                    .with_lane_inputs(super::LaneInputStats::NotApplicable),
                OperatorStats::new(3, SafeDetail::truncating("disabled")),
            ],
        );
        for _ in 0..2 {
            builder.apply_task_operator_stats(&info, fragment).unwrap();
        }
        let mut one = ProfileTerminalBuilder::new();
        one.apply_task_operator_stats(&info, fragment).unwrap();
        let single = one.finish_analysis().1[&(fragment, 3)].lanes["sort"];
        assert!(!super::operators_are_complete(
            &Default::default(),
            fragment
        ));
        assert_eq!(single.mean(), Some(1.5));
        let percent = single.relative_stddev_percent().unwrap();
        assert_eq!(
            format!("{percent:.2}"),
            if task == 4 { "173.21" } else { "74.54" }
        );
    }
    let (profiles, groups) = builder.finish_analysis();
    assert_eq!(profiles.into_profiles().len(), 2);
    let inputs = &groups[&(fragment, 3)].lanes;
    assert_eq!(
        inputs["sort"],
        SqlExplainLaneInput::Complete {
            nonempty: 4,
            instances: 8,
            sum: 12,
            sum_squares: 50,
        }
    );
    assert_eq!(inputs["sort"].mean(), Some(1.5));
    assert_eq!(
        format!("{:.2}", inputs["sort"].relative_stddev_percent().unwrap()),
        "133.33"
    );
    assert_eq!(
        inputs["sink"],
        SqlExplainLaneInput::Complete {
            nonempty: 3,
            instances: 4,
            sum: 11,
            sum_squares: 49,
        }
    );
    assert_eq!(inputs["source"], SqlExplainLaneInput::NotApplicable);
    assert_eq!(inputs["disabled"], SqlExplainLaneInput::Unavailable);
    assert_eq!(inputs["empty"].mean(), Some(0.0));
    assert_eq!(inputs["empty"].relative_stddev_percent(), None);
}

#[test]
fn absent_task_operator_or_summary_and_truncation_leave_lane_inputs_incomplete() {
    use super::SqlExplainLaneInput;
    let fragment = FragmentId::new(7);
    let complete = finished_task_info(2, 4, vec![lane_operator("sort", &[1])]);
    let other = finished_task_info(2, 5, vec![]);
    let unobserved = OperatorStats::new(3, SafeDetail::truncating("sort"));
    for next in [
        None,
        Some(other.clone()),
        Some(finished_task_info(2, 5, vec![unobserved])),
        Some(FinalTaskInfo::new(
            other.key(),
            vec![lane_operator("sort", &[1])],
            true,
        )),
    ] {
        let mut builder = ProfileTerminalBuilder::new();
        builder
            .apply_task_operator_stats(&complete, fragment)
            .unwrap();
        if let Some(info) = next {
            builder.apply_task_operator_stats(&info, fragment).unwrap();
        } else {
            builder.apply_missing_task_information(other.key().identity(), fragment);
        }
        let groups = builder.finish_analysis().1;
        assert!(!super::operators_are_complete(&groups, fragment));
        let inputs = groups[&(fragment, 3)].lanes["sort"];
        assert_eq!(inputs, SqlExplainLaneInput::Incomplete);
        assert!(inputs.mean().is_none());
        assert!(inputs.relative_stddev_percent().is_none());
    }
}

#[test]
fn a_fragment_is_complete_once_every_task_reported_each_operator() {
    let fragment = FragmentId::new(7);
    let mut builder = ProfileTerminalBuilder::new();
    for task in [4, 5] {
        let info = finished_task_info(2, task, vec![lane_operator("sort", &[1, 0])]);
        builder.apply_task_operator_stats(&info, fragment).unwrap();
    }
    let groups = builder.finish_analysis().1;
    assert!(super::operators_are_complete(&groups, fragment));
    assert!(!super::operators_are_complete(&groups, FragmentId::new(8)));
}

/// Exercise the coordinator's reader as missing telemetry would silently
/// omit the RuntimeFilterApply line.
#[test]
fn a_final_node_execution_contribution_produces_the_runtime_filter_apply_line() {
    let execution_id =
        QueryExecutionId::new(QueryId::new(10, 20), AttemptId::new(1).expect("attempt id"))
            .expect("execution id");
    let telemetry = runtime_filter_contribution(1, 11, 6_000, 20);

    let mut builder = ProfileTerminalBuilder::new();
    builder
        .apply_runtime_filter_contribution(
            execution_id,
            test_worker_process_id_value(1),
            &telemetry,
        )
        .expect("a final node execution contribution applies");

    let trees = builder
        .finish()
        .into_profiles()
        .into_iter()
        .map(super::FragmentProfileTree::into_tree)
        .collect::<Vec<_>>();
    let apply = super::collect_worker_runtime_filter_apply_from_profile_trees(&trees)
        .expect("the carried contribution renders an apply line");
    assert_eq!(
        apply.to_string(),
        "RuntimeFilterApply: input_rows=6000 output_rows=20"
    );
}

/// An operator's carried counters land where this coordinator's own readers
/// look for them.
///
/// The defect this catches: a rebuilt task tree that keeps the rows and
/// the time and drops everything else. The producer stays correct, the
/// projection stays correct, the wire stays correct -- and every
/// name-keyed counter reader in `completion.rs` still reports zero,
/// because the names never made it into a tree. This drives the real
/// projection this coordinator consumes and then asks this coordinator's own
/// formatter, rather than asserting on the tree shape.
#[test]
fn an_operators_carried_counters_reach_this_coordinators_counter_readers() {
    use novarocks_execution_types::status::OperatorCounter;

    let mut builder = ProfileTerminalBuilder::new();
    builder
        .apply_task_operator_stats(
            &finished_task_info(
                2,
                4,
                vec![
                    OperatorStats::new(3, SafeDetail::new("ConnectorScan").expect("detail"))
                        .with_rows(0, 6)
                        .with_counters(vec![
                            OperatorCounter::new(
                                SafeDetail::new("ConnectorPageSourcesOpened").unwrap(),
                                2,
                            ),
                            OperatorCounter::new(
                                SafeDetail::new("ConnectorSplitsRead").unwrap(),
                                5,
                            ),
                        ]),
                ],
            ),
            FragmentId::new(7),
        )
        .expect("task operator statistics");

    let trees = builder
        .finish()
        .into_profiles()
        .into_iter()
        .map(super::FragmentProfileTree::into_tree)
        .collect::<Vec<_>>();
    assert_eq!(
        super::format_counter_sums_from_profile_trees(
            &trees,
            &["ConnectorPageSourcesOpened", "ConnectorSplitsRead"],
            "ConnectorMetrics",
        ),
        Some("ConnectorMetrics: ConnectorPageSourcesOpened=2 ConnectorSplitsRead=5".to_owned()),
    );
}

#[test]
fn merge_rows_keep_each_task_zero_truncation_and_absence_in_the_original_fragment() {
    use novarocks_execution_types::status::OperatorCounter;
    let fragment = FragmentId::new(7);
    let mut builder = ProfileTerminalBuilder::new();
    let metric = |name: &str, value| OperatorCounter::new(SafeDetail::truncating(name), value);
    let source = OperatorStats::new(3, SafeDetail::truncating("remoteSource"))
        .with_counters(vec![
            metric("receivedRows", 5),
            metric("mergedRows", 4),
            metric("skippedRows", 2),
        ])
        .with_output_rows(2)
        .with_peak_memory_bytes(31);
    let relay = OperatorStats::new(3, SafeDetail::truncating("LocalExchangeSource"))
        .with_output_rows(9)
        .with_peak_memory_bytes(70);
    let partial = OperatorStats::new(3, SafeDetail::truncating("remoteSource"))
        .with_output_rows(0)
        .with_counters(vec![metric("mergedRows", 0)])
        .with_counters_truncated();
    let info = finished_task_info(2, 4, vec![relay, source.clone()]);
    for report in [
        &info,
        &info,
        &finished_task_info(2, 5, vec![partial]),
        &finished_task_info(2, 6, vec![]),
    ] {
        builder.apply_task_operator_stats(report, fragment).unwrap();
    }
    builder
        .apply_task_operator_stats(&finished_task_info(3, 1, vec![source]), FragmentId::new(8))
        .unwrap();
    builder.apply_missing_task_information(
        finished_task_info(2, 7, vec![]).key().identity(),
        fragment,
    );
    let profiles = builder.finish().into_profiles();
    let tasks = super::collect_merge_tasks(&profiles, fragment, 3);
    assert_eq!(tasks.len(), 4);
    let first = &tasks[0];
    assert_eq!(
        (first.received, first.merged, first.skipped, first.output),
        (Some(5), Some(4), Some(2), Some(2))
    );
    assert_eq!(first.peak_bytes, Some(31));
    assert_eq!(first.time_ns, None);
    assert!(!first.counters_truncated);
    assert_eq!(tasks[1].merged, Some(0));
    assert_eq!(tasks[1].output, Some(0));
    assert_eq!(tasks[1].skipped, None);
    assert!(tasks[1].counters_truncated);
    assert!(
        tasks[2..]
            .iter()
            .all(|t| t.merged.is_none() && t.output.is_none())
    );
    assert_ne!(tasks[2].scope, tasks[3].scope);
}

#[test]
fn exchange_output_preserves_each_task_and_missing_counter() {
    let make_task = |name, rows: Option<i64>| {
        let task = super::RuntimeProfile::new(name);
        let counters = task
            .child("EXCHANGE_SINK (plan_node_id=13)")
            .child(super::OPERATOR_COUNTERS);
        counters.counter_set_unit("UnitsPublished", 3);
        if let Some(rows) = rows {
            counters.counter_set_unit("RowsPublished", rows);
        }
        task.to_tree()
    };
    let trees = [
        make_task("Task (stage=2 task=4)", Some(60)),
        make_task("Task (stage=2 task=5)", None),
    ];
    assert_eq!(
        super::format_exchange_output_from_profile_trees(&trees),
        [
            "ExchangeOutput: scope=\"Task (stage=2 task=4)\" operator=\"EXCHANGE_SINK (plan_node_id=13)\" UnitsPublished=3 RowsPublished=60",
            "ExchangeOutput: scope=\"Task (stage=2 task=5)\" operator=\"EXCHANGE_SINK (plan_node_id=13)\" UnitsPublished=3",
        ],
    );
}

#[test]
fn scan_rows_count_only_rows_reported_by_the_scan_source() {
    use novarocks_execution_types::status::OperatorCounter;

    let fragment_id = FragmentId::new(7);
    let mut builder = ProfileTerminalBuilder::new();
    for (task, rows) in [(4, 1), (5, 2), (6, 0)] {
        let scan = OperatorStats::new(3, SafeDetail::new("ConnectorScan").unwrap())
            .with_output_rows(rows)
            .with_counters(vec![OperatorCounter::new(
                SafeDetail::new(SCAN_SOURCE_ROWS_READ).unwrap(),
                rows as i64,
            )]);
        let relay = OperatorStats::new(3, SafeDetail::new("LocalExchangeSource").unwrap())
            .with_output_rows(rows);
        builder
            .apply_task_operator_stats(&finished_task_info(2, task, vec![scan, relay]), fragment_id)
            .unwrap();
    }
    let actuals = collect_per_fragment_actuals(&builder.finish().into_profiles());
    assert_eq!(actuals[&fragment_id][&3].reported_output_rows(), 3);
}

#[test]
fn join_key_work_keeps_original_task_counters_separate_and_absence_visible() {
    use novarocks_execution_types::status::OperatorCounter;

    let mut builder = ProfileTerminalBuilder::new();
    for (task, partitions, workers) in [(4, 4, 3), (5, 1, 2)] {
        let counters = [
            ("JoinFullPartitions", partitions),
            ("JoinFullDirect", i64::from(partitions == 1)),
            ("JoinKProgressWorkers", workers),
        ]
        .into_iter()
        .map(|(name, value)| OperatorCounter::new(SafeDetail::new(name).unwrap(), value))
        .collect();
        builder
            .apply_task_operator_stats(
                &finished_task_info(
                    2,
                    task,
                    vec![
                        OperatorStats::new(3, SafeDetail::new("COMPILED_JOIN_FINALIZE").unwrap())
                            .with_counters(counters),
                        OperatorStats::new(4, SafeDetail::new("OtherOperator").unwrap()),
                    ],
                ),
                FragmentId::new(7),
            )
            .unwrap();
    }
    let trees = builder
        .finish()
        .into_profiles()
        .into_iter()
        .map(super::FragmentProfileTree::into_tree)
        .collect::<Vec<_>>();
    let lines = super::format_join_key_work_from_profile_trees(&trees);
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("Task (stage=2 task=4)"));
    assert!(lines[0].contains("JoinFullPartitions=4"));
    assert!(lines[0].contains("JoinFullDirect=0"));
    assert!(lines[0].contains("JoinKProgressWorkers=3"));
    assert!(lines[1].contains("Task (stage=2 task=5)"));
    assert!(lines[1].contains("JoinFullPartitions=1"));
    assert!(lines[1].contains("JoinFullDirect=1"));
    assert!(lines[1].contains("JoinKProgressWorkers=2"));
    assert!(
        lines
            .iter()
            .all(|line| !line.contains("JoinGroupPartitions"))
    );
}

#[test]
fn peak_memory_keeps_only_reported_instance_maxima_in_the_original_fragment() {
    let mut builder = ProfileTerminalBuilder::new();
    let scan = || OperatorStats::new(3, SafeDetail::truncating("scan"));
    let left = FragmentId::new(7);
    let right = FragmentId::new(8);
    for (fragment, info) in [
        (
            left,
            finished_task_info(
                2,
                4,
                vec![
                    scan().with_output_rows(8).with_peak_memory_bytes(64),
                    OperatorStats::new(3, SafeDetail::truncating("filter"))
                        .with_peak_memory_bytes(32),
                    OperatorStats::new(4, SafeDetail::truncating("project"))
                        .with_peak_memory_bytes(0),
                    OperatorStats::new(5, SafeDetail::truncating("sink")).with_output_rows(5),
                ],
            ),
        ),
        (
            left,
            finished_task_info(
                2,
                5,
                vec![scan().with_output_rows(1).with_peak_memory_bytes(48)],
            ),
        ),
        (
            left,
            finished_task_info(2, 6, vec![scan().with_output_rows(2)]),
        ),
        (
            right,
            finished_task_info(3, 1, vec![scan().with_peak_memory_bytes(u64::MAX)]),
        ),
    ] {
        builder.apply_task_operator_stats(&info, fragment).unwrap();
    }
    let actuals = collect_per_fragment_actuals(&builder.finish().into_profiles());
    assert_eq!(actuals[&left][&3].output_rows, 11);
    assert_eq!(actuals[&left][&3].peak_mem_bytes, Some(64));
    assert_eq!(actuals[&left][&4].peak_mem_bytes, Some(0));
    assert_eq!(actuals[&left][&5].peak_mem_bytes, None);
    assert_eq!(actuals[&right][&3].peak_mem_bytes, Some(u64::MAX));
}

#[test]
fn a_task_profile_keeps_the_fragment_supplied_by_the_caller() {
    let mut builder = ProfileTerminalBuilder::new();
    builder
        .apply_task_operator_stats(
            &finished_task_info(
                2,
                4,
                vec![
                    OperatorStats::new(5, SafeDetail::new("HASH_JOIN").expect("detail"))
                        .with_rows(6, 3)
                        .with_times(executed(10_000, 0, 0)),
                    OperatorStats::new(3, SafeDetail::new("SCAN").expect("detail"))
                        .with_rows(0, 6)
                        .with_times(executed(4_000, 0, 0)),
                ],
            ),
            FragmentId::new(7),
        )
        .expect("task operator statistics");
    // A second task of the same stage: two instances of one fragment merge
    // under the one key rather than becoming two fragments.
    builder
        .apply_task_operator_stats(
            &finished_task_info(
                2,
                5,
                vec![
                    OperatorStats::new(3, SafeDetail::new("SCAN").expect("detail"))
                        .with_rows(0, 2)
                        .with_times(executed(1_000, 0, 0)),
                ],
            ),
            FragmentId::new(7),
        )
        .expect("task operator statistics");

    let profiles = builder.finish().into_profiles();
    assert_eq!(profiles.len(), 2);
    assert!(
        profiles[0]
            .tree
            .root
            .name
            .starts_with("Task (stage=2 task=4"),
        "{}",
        profiles[0].tree.root.name
    );

    let by_fragment = collect_per_fragment_profile_summaries(&profiles);
    assert_eq!(
        by_fragment.keys().copied().collect::<Vec<_>>(),
        vec![FragmentId::new(7)],
        "the only fragment key is the sealed fragment the caller named"
    );
    let fragment = &by_fragment[&FragmentId::new(7)];
    assert_eq!(fragment.task_count, 2);
    assert_eq!(fragment.operator_active_time_ns, 15_000);
}

#[test]
fn collects_actuals_clamps_negative_operator_total_time() {
    let profiler = Profiler::new("Fragment");
    let op = profiler.child("SCAN (plan_node_id=2)");
    let common = op.child("CommonMetrics");
    let total = common.add_timer("OperatorExecutionTime");
    total.set(-10_000);
    total.set_min(-5_000);
    total.set_max(-1_000);

    let tree = profiler.to_tree();
    let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);
    let m = actuals.get(&2).expect("node 2 metrics");
    assert_eq!(m.total_time_ns, 0);
    assert_eq!(m.total_time_min_ns, 0);
    assert_eq!(m.total_time_max_ns, 0);
}

/// Times in nanoseconds. The two calls split the elapsed time unevenly so that
/// a reader of only one of them sees a different total.
fn executed(wall: u64, cpu: u64, blocked: u64) -> novarocks_execution_types::OperatorTimes {
    use novarocks_execution_types::{OperatorTime, OperatorTimes};
    use std::time::Duration;
    OperatorTimes {
        add_input: OperatorTime {
            cpu: Duration::from_nanos(cpu),
            wall: Duration::from_nanos(1),
        },
        get_output: OperatorTime {
            cpu: Duration::ZERO,
            wall: Duration::from_nanos(wall - 1),
        },
        finish: OperatorTime::default(),
        blocked: Duration::from_nanos(blocked),
    }
}

#[test]
fn a_node_adds_up_the_work_of_every_operator_instead_of_the_longest_one() {
    use novarocks_execution_types::OperatorPosition;
    let position = |pipeline_id, operator_id| OperatorPosition {
        pipeline_id,
        operator_id,
    };
    let fragment = FragmentId::new(7);
    let row = |name: &str, at, times| {
        OperatorStats::new(3, SafeDetail::new(name).unwrap())
            .with_position(at)
            .with_times(times)
    };
    let mut builder = ProfileTerminalBuilder::new();
    // One node runs two operators in the first Task and one in the second.
    for (task, rows) in [
        (
            1,
            vec![
                row("sort", position(1, 2), executed(2_000_000, 600_000, 40)),
                row("sort", position(6, 0), executed(3_000_000, 700_000, 2)),
            ],
        ),
        (
            2,
            vec![row("sort", position(1, 2), executed(400_000, 0, 0))],
        ),
    ] {
        builder
            .apply_task_operator_stats(&finished_task_info(2, task, rows), fragment)
            .unwrap();
    }
    let profiles = builder.finish().into_profiles();
    let node = collect_per_fragment_actuals(&profiles)[&fragment][&3];
    assert_eq!(node.total_time_ns, 5_400_000);
    assert_eq!(node.cpu_time_ns, 1_300_000);
    assert_eq!(node.total_time_max_ns, 3_000_000);
    assert_eq!(node.total_time_min_ns, 400_000);
    let summary = collect_per_fragment_profile_summaries(&profiles)[&fragment];
    assert_eq!(summary.operator_active_time_ns, 5_400_000);
    assert_eq!(summary.operator_cpu_time_ns, 1_300_000);
    assert_eq!(summary.operator_blocked_time_ns, 42);
}

#[test]
fn an_operator_at_two_positions_still_counts_its_task_once() {
    let fragment = FragmentId::new(7);
    let both = |first, second| {
        vec![
            scan_operator(Some(first), Some(0)),
            scan_operator(Some(second), Some(0)),
        ]
    };
    let mut builder = ProfileTerminalBuilder::new();
    for (task, rows) in [(1, both(1, 2)), (2, both(4, 8))] {
        builder
            .apply_task_operator_stats(&finished_task_info(2, task, rows), fragment)
            .unwrap();
    }
    assert_eq!(
        builder.finish_analysis().1[&(fragment, 3)].from_cache,
        Some(15)
    );

    // Two rows of one Task cannot stand in for the Task that reported none.
    let mut builder = ProfileTerminalBuilder::new();
    for (task, rows) in [(1, both(1, 2)), (2, vec![])] {
        builder
            .apply_task_operator_stats(&finished_task_info(2, task, rows), fragment)
            .unwrap();
    }
    assert_eq!(builder.finish_analysis().1[&(fragment, 3)].from_cache, None);
}

#[test]
fn merging_operators_of_a_node_adds_their_times_and_keeps_the_extremes() {
    let mut actuals = std::collections::HashMap::new();
    merge_actual_metrics(
        &mut actuals,
        9,
        ActualMetrics {
            output_rows: 100,
            total_time_ns: 100,
            peak_mem_bytes: Some(64),
            total_time_max_ns: 100,
            total_time_min_ns: 80,
            build_ht_ns: 20,
            search_ns: 30,
            out_build_ns: 35,
            out_probe_ns: 40,
            ..ActualMetrics::default()
        },
    );
    merge_actual_metrics(
        &mut actuals,
        9,
        ActualMetrics {
            output_rows: 3,
            total_time_ns: 10,
            peak_mem_bytes: Some(8),
            total_time_max_ns: 120,
            total_time_min_ns: 1,
            build_ht_ns: 25,
            search_ns: 10,
            out_build_ns: 45,
            out_probe_ns: 15,
            ..ActualMetrics::default()
        },
    );

    assert_eq!(
        actuals.get(&9).copied(),
        Some(ActualMetrics {
            output_rows: 103,
            total_time_ns: 110,
            peak_mem_bytes: Some(64),
            total_time_max_ns: 120,
            total_time_min_ns: 1,
            build_ht_ns: 25,
            search_ns: 30,
            out_build_ns: 45,
            out_probe_ns: 40,
            ..ActualMetrics::default()
        })
    );
}
