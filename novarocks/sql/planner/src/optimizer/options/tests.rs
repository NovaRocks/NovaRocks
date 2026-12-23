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

//! Check the translation of session settings into private optimizer options.

use super::*;

#[test]
fn default_enables_all_rules() {
    let opts = OptimizerOptions::default_settings();
    assert!(opts.is_enabled("AnyRuleName"));
    assert!(opts.is_enabled("PushDownPredicateScan"));
}

#[test]
fn disable_blocks_named_rule_only() {
    let mut opts = OptimizerOptions::default_settings();
    opts.disable("PushDownPredicateScan");
    assert!(!opts.is_enabled("PushDownPredicateScan"));
    assert!(opts.is_enabled("PushDownPredicateProject"));
}

#[test]
fn defaults_match_existing_optimizer_constants() {
    let opts = OptimizerOptions::default_settings();
    assert_eq!(opts.rewrite_max_iterations, 32);
    assert_eq!(opts.cbo_max_groups, 5000);
    assert_eq!(opts.optimize_timeout, Duration::from_secs(10));
}

#[test]
fn from_session_copies_disabled_rules() {
    let settings = SessionOptimizerSettings {
        disabled_rules: vec!["JoinCommutativity".to_string(), "FooRule".to_string()],
        ..Default::default()
    };
    let opts = OptimizerOptions::from_session(&settings);
    assert!(!opts.is_enabled("JoinCommutativity"));
    assert!(!opts.is_enabled("FooRule"));
    assert!(opts.is_enabled("UnrelatedRule"));
}

#[test]
fn from_session_empty_disabled_rules_enables_everything() {
    let settings = SessionOptimizerSettings::default();
    let opts = OptimizerOptions::from_session(&settings);
    assert!(opts.is_enabled("JoinCommutativity"));
    assert!(opts.is_enabled("AnyRuleAtAll"));
}

#[test]
fn disabling_cse_via_session_disables_rule() {
    let settings = SessionOptimizerSettings {
        enable_common_subexpr_reuse: Some(false),
        ..Default::default()
    };
    let opts = OptimizerOptions::from_session(&settings);
    assert!(!opts.is_enabled(crate::optimizer::cse_pass::CSE_RULE));
}

#[test]
fn cse_session_default_and_true_enable_rule() {
    let default_opts = OptimizerOptions::from_session(&SessionOptimizerSettings::default());
    assert!(default_opts.is_enabled(crate::optimizer::cse_pass::CSE_RULE));

    let settings = SessionOptimizerSettings {
        enable_common_subexpr_reuse: Some(true),
        ..Default::default()
    };
    let opts = OptimizerOptions::from_session(&settings);
    assert!(opts.is_enabled(crate::optimizer::cse_pass::CSE_RULE));
}

#[test]
fn runtime_filter_thresholds_default_to_starrocks() {
    let o = OptimizerOptions::default_settings();
    assert_eq!(o.rf_build_max_bytes, 64 * 1024 * 1024);
    assert_eq!(o.rf_build_min_bytes, 128 * 1024);
    assert_eq!(o.rf_probe_min_bytes, 100 * 1024);
    assert!((o.rf_probe_min_selectivity - 0.5).abs() < 1e-9);
    assert_eq!(o.rf_max_count, 1024);
}

#[test]
fn runtime_filter_max_count_default_is_stable() {
    assert_eq!(OptimizerOptions::default_settings().rf_max_count, 1024);
}

#[test]
fn default_settings_carry_cost_options() {
    let opts = OptimizerOptions::default_settings();
    let default_cost_options = crate::optimizer::cost::CostOptions::default();

    assert_eq!(
        opts.cost_options.cpu_weight,
        default_cost_options.cpu_weight
    );
    assert_eq!(
        opts.cost_options.memory_weight,
        default_cost_options.memory_weight
    );
    assert_eq!(
        opts.cost_options.network_weight,
        default_cost_options.network_weight
    );
}

#[test]
fn from_session_overrides_rf_thresholds() {
    let s = SessionOptimizerSettings {
        rf_build_max_bytes: Some(1),
        rf_probe_min_selectivity: Some(0.9),
        ..Default::default()
    };
    let o = OptimizerOptions::from_session(&s);
    assert_eq!(o.rf_build_max_bytes, 1);
    assert!((o.rf_probe_min_selectivity - 0.9).abs() < 1e-9);
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn from_session_overrides_profile_and_syncs_backend_factor() {
    let mut settings = SessionOptimizerSettings::default();
    settings.cbo_broadcast_backend_count = Some(16.0);
    settings.cbo_broadcast_node_mem_budget_bytes = Some(256.0 * 1024.0 * 1024.0);
    let opts = OptimizerOptions::from_session(&settings);
    assert_eq!(opts.cost_options.profile.effective_backend_count, 16.0);
    assert_eq!(opts.cost_options.backend_factor, 16.0);
    assert_eq!(
        opts.cost_options.profile.per_node_build_memory_budget_bytes,
        256.0 * 1024.0 * 1024.0
    );
    // LAYER 2 network budget is cluster-wide, not per-backend.
    assert_eq!(
        opts.cost_options
            .profile
            .cluster_broadcast_network_budget_bytes,
        256.0 * 1024.0 * 1024.0
    );
}

#[test]
fn from_session_default_keeps_ci_baseline_profile() {
    let opts = OptimizerOptions::from_session(&SessionOptimizerSettings::default());
    assert_eq!(opts.cost_options.profile.effective_backend_count, 3.0);
    assert_eq!(opts.cost_options.backend_factor, 3.0);
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn from_session_uses_admission_snapshot_when_set_unset() {
    let mut settings = SessionOptimizerSettings::default();
    settings.cost_estimation_worker_count = None;
    settings.effective_backend_count = Some(11.0);
    let default_per_node = CostOptions::default()
        .profile
        .per_node_build_memory_budget_bytes;
    let opts = OptimizerOptions::from_session(&settings);
    assert_eq!(opts.cost_options.profile.effective_backend_count, 11.0);
    assert_eq!(opts.cost_options.backend_factor, 11.0);
    assert_eq!(
        opts.cost_options
            .profile
            .cluster_broadcast_network_budget_bytes,
        default_per_node
    );
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn from_session_explicit_set_overrides_admission_snapshot() {
    // SET takes precedence over the admission-frozen estimate.
    let mut settings = SessionOptimizerSettings::default();
    settings.cost_estimation_worker_count = Some(7);
    settings.effective_backend_count = Some(3.0);
    let opts = OptimizerOptions::from_session(&settings);
    assert_eq!(opts.cost_options.profile.effective_backend_count, 7.0);
    assert_eq!(settings.effective_backend_count, Some(3.0));
}

#[test]
fn join_preferences_reach_the_optimizer_and_separate_compilation_digests() {
    let settings = SessionOptimizerSettings::declaration_defaults();
    let defaults = OptimizerOptions::from_session(&settings);
    assert_eq!(
        defaults.join_distribution_type,
        JoinDistributionType::Automatic
    );
    assert_eq!(
        defaults.join_max_broadcast_table_size_bytes,
        100 * 1024 * 1024
    );
    let digest = settings.stable_digest_material();
    for override_settings in [
        SessionOptimizerSettings {
            join_distribution_type: Some(JoinDistributionType::Partitioned),
            ..settings.clone()
        },
        SessionOptimizerSettings {
            join_max_broadcast_table_size_bytes: Some(0),
            ..settings.clone()
        },
        SessionOptimizerSettings {
            cost_estimation_worker_count: Some(16),
            ..settings.clone()
        },
    ] {
        assert_ne!(override_settings.stable_digest_material(), digest);
        let opts = OptimizerOptions::from_session(&override_settings);
        assert_eq!(
            Some(opts.join_distribution_type),
            override_settings.join_distribution_type
        );
        assert_eq!(
            Some(opts.join_max_broadcast_table_size_bytes),
            override_settings.join_max_broadcast_table_size_bytes
        );
    }
}

#[test]
fn sqlx2_optimizer_uses_admission_frozen_query_mem_limit() {
    let opts = OptimizerOptions::from_session(&SessionOptimizerSettings {
        optimizer_query_mem_limit_bytes: Some(512.0 * 1024.0 * 1024.0),
        ..Default::default()
    });

    assert_eq!(
        opts.cost_options.profile.query_mem_limit_bytes,
        512.0 * 1024.0 * 1024.0
    );
    assert_eq!(
        opts.cost_options.profile.per_node_build_memory_budget_bytes,
        256.0 * 1024.0 * 1024.0
    );
    assert_eq!(
        opts.cost_options
            .profile
            .cluster_broadcast_network_budget_bytes,
        256.0 * 1024.0 * 1024.0
    );
}

#[test]
fn reorder_knobs_default_to_starrocks() {
    let o = OptimizerOptions::default_settings();
    assert!(o.reorder.enable_dp);
    assert!(o.reorder.enable_greedy);
    assert_eq!(o.reorder.max_reorder_node_use_exhaustive, 4);
    assert_eq!(o.reorder.max_reorder_node_use_dp, 10);
    assert_eq!(o.reorder.max_reorder_node_use_greedy, 16);
    assert_eq!(o.reorder.max_reorder_node, 50);
}

#[test]
fn from_session_overrides_reorder_knobs() {
    let s = SessionOptimizerSettings {
        enable_dp_join_reorder: Some(false),
        enable_greedy_join_reorder: Some(false),
        max_reorder_node_use_exhaustive: Some(2),
        max_reorder_node_use_dp: Some(7),
        max_reorder_node_use_greedy: Some(9),
        max_reorder_node: Some(40),
        ..Default::default()
    };
    let o = OptimizerOptions::from_session(&s);
    assert!(!o.reorder.enable_dp);
    assert!(!o.reorder.enable_greedy);
    assert_eq!(o.reorder.max_reorder_node_use_exhaustive, 2);
    assert_eq!(o.reorder.max_reorder_node_use_dp, 7);
    assert_eq!(o.reorder.max_reorder_node_use_greedy, 9);
    assert_eq!(o.reorder.max_reorder_node, 40);
}

#[test]
fn from_session_reorder_knobs_default_when_unset() {
    // No session override → ReorderOptions stays at StarRocks defaults.
    let o = OptimizerOptions::from_session(&SessionOptimizerSettings::default());
    assert!(o.reorder.enable_dp);
    assert_eq!(o.reorder.max_reorder_node_use_dp, 10);
}

#[test]
fn session_can_disable_cross_exchange_rf() {
    let mut settings = SessionOptimizerSettings::default();
    let opts = OptimizerOptions::from_session(&settings);
    assert!(opts.allow_cross_exchange_rf);

    settings.allow_cross_exchange_rf = Some(false);
    let opts = OptimizerOptions::from_session(&settings);
    assert!(!opts.allow_cross_exchange_rf);
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn global_runtime_filter_defaults_enabled_and_honors_explicit_override() {
    let settings = SessionOptimizerSettings::default();
    assert!(settings.global_runtime_filter_enabled());

    let mut off = SessionOptimizerSettings::default();
    off.enable_global_runtime_filter = Some(false);
    assert!(!off.global_runtime_filter_enabled());

    let mut on = SessionOptimizerSettings::default();
    on.enable_global_runtime_filter = Some(true);
    assert!(on.global_runtime_filter_enabled());
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn mv_rewrite_enabled_defaults_to_true() {
    let settings = SessionOptimizerSettings::default();
    assert!(settings.mv_rewrite_enabled());
    let mut off = SessionOptimizerSettings::default();
    off.enable_materialized_view_rewrite = Some(false);
    assert!(!off.mv_rewrite_enabled());
    let mut on = SessionOptimizerSettings::default();
    on.enable_materialized_view_rewrite = Some(true);
    assert!(on.mv_rewrite_enabled());
}
