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

fn workers(count: u32) -> OptimizerWorkerCount {
    OptimizerWorkerCount::new(NonZeroU32::new(count))
}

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
    assert_eq!(opts.optimize_timeout, Duration::from_secs(10));
}

#[test]
fn from_session_copies_disabled_rules() {
    let settings = SessionOptimizerSettings {
        disabled_rules: vec!["JoinCommutativity".to_string(), "FooRule".to_string()],
        ..Default::default()
    };
    let opts = OptimizerOptions::from_session(&settings, OptimizerWorkerCount::UNKNOWN);
    assert!(!opts.is_enabled("JoinCommutativity"));
    assert!(!opts.is_enabled("FooRule"));
    assert!(opts.is_enabled("UnrelatedRule"));
}

#[test]
fn from_session_empty_disabled_rules_enables_everything() {
    let settings = SessionOptimizerSettings::default();
    let opts = OptimizerOptions::from_session(&settings, OptimizerWorkerCount::UNKNOWN);
    assert!(opts.is_enabled("JoinCommutativity"));
    assert!(opts.is_enabled("AnyRuleAtAll"));
}

#[test]
fn disabling_cse_via_session_disables_rule() {
    let settings = SessionOptimizerSettings {
        enable_common_subexpr_reuse: Some(false),
        ..Default::default()
    };
    let opts = OptimizerOptions::from_session(&settings, OptimizerWorkerCount::UNKNOWN);
    assert!(!opts.is_enabled(crate::optimizer::cse_pass::CSE_RULE));
}

#[test]
fn cse_session_default_and_true_enable_rule() {
    let default_opts = OptimizerOptions::from_session(
        &SessionOptimizerSettings::default(),
        OptimizerWorkerCount::UNKNOWN,
    );
    assert!(default_opts.is_enabled(crate::optimizer::cse_pass::CSE_RULE));

    let settings = SessionOptimizerSettings {
        enable_common_subexpr_reuse: Some(true),
        ..Default::default()
    };
    let opts = OptimizerOptions::from_session(&settings, OptimizerWorkerCount::UNKNOWN);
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
    let o = OptimizerOptions::from_session(&s, OptimizerWorkerCount::UNKNOWN);
    assert_eq!(o.rf_build_max_bytes, 1);
    assert!((o.rf_probe_min_selectivity - 0.9).abs() < 1e-9);
}

#[test]
fn from_session_default_keeps_ci_baseline_profile() {
    let opts = OptimizerOptions::from_session(
        &SessionOptimizerSettings::default(),
        OptimizerWorkerCount::UNKNOWN,
    );
    assert_eq!(opts.cost_options.profile.effective_backend_count, 3.0);
    assert_eq!(opts.cost_options.backend_factor, 3.0);
}

#[test]
fn from_session_uses_the_observed_worker_count_when_set_unset() {
    let settings = SessionOptimizerSettings {
        cost_estimation_worker_count: None,
        ..Default::default()
    };
    let opts = OptimizerOptions::from_session(&settings, workers(11));
    assert_eq!(opts.cost_options.profile.effective_backend_count, 11.0);
    assert_eq!(opts.cost_options.backend_factor, 11.0);
}

#[test]
fn from_session_explicit_set_overrides_the_observed_worker_count() {
    let settings = SessionOptimizerSettings {
        cost_estimation_worker_count: Some(7),
        ..Default::default()
    };
    for observed in [workers(3), OptimizerWorkerCount::UNKNOWN] {
        let opts = OptimizerOptions::from_session(&settings, observed);
        assert_eq!(opts.cost_options.profile.effective_backend_count, 7.0);
        assert_eq!(opts.cost_options.backend_factor, 7.0);
    }
}

#[test]
fn join_preferences_reach_the_optimizer() {
    let settings = SessionOptimizerSettings::declaration_defaults();
    let defaults = OptimizerOptions::from_session(&settings, OptimizerWorkerCount::UNKNOWN);
    assert_eq!(
        defaults.cost_options.join_distribution_type,
        JoinDistributionType::Automatic
    );
    assert_eq!(
        defaults.cost_options.join_max_broadcast_table_size_bytes,
        100 * 1024 * 1024
    );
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
        SessionOptimizerSettings {
            join_reordering_strategy: Some(JoinReorderingStrategy::None),
            ..settings.clone()
        },
        SessionOptimizerSettings {
            max_reordered_joins: Some(2),
            ..settings.clone()
        },
    ] {
        let opts =
            OptimizerOptions::from_session(&override_settings, OptimizerWorkerCount::UNKNOWN);
        if let Some(workers) = override_settings.cost_estimation_worker_count {
            assert_eq!(
                opts.cost_options.profile.effective_backend_count,
                f64::from(workers)
            );
        }
        assert_eq!(
            Some(opts.cost_options.join_distribution_type),
            override_settings.join_distribution_type
        );
        assert_eq!(
            Some(opts.cost_options.join_max_broadcast_table_size_bytes),
            override_settings.join_max_broadcast_table_size_bytes
        );
        assert_eq!(
            Some(opts.join_reordering_strategy),
            override_settings.join_reordering_strategy
        );
        assert_eq!(
            Some(opts.max_reordered_joins),
            override_settings.max_reordered_joins
        );
    }
}

#[test]
fn join_reordering_defaults_apply_without_session_overrides() {
    let opts = OptimizerOptions::from_session(
        &SessionOptimizerSettings::default(),
        OptimizerWorkerCount::UNKNOWN,
    );
    assert_eq!(
        opts.join_reordering_strategy,
        JoinReorderingStrategy::Automatic
    );
    assert_eq!(opts.max_reordered_joins, 8);
}

#[test]
fn sqlx2_optimizer_uses_admission_frozen_query_mem_limit() {
    let opts = OptimizerOptions::from_session(
        &SessionOptimizerSettings {
            optimizer_query_mem_limit_bytes: Some(512.0 * 1024.0 * 1024.0),
            ..Default::default()
        },
        OptimizerWorkerCount::UNKNOWN,
    );

    assert_eq!(
        opts.cost_options.profile.query_mem_limit_bytes,
        512.0 * 1024.0 * 1024.0
    );
}

#[test]
fn session_can_disable_cross_exchange_rf() {
    let mut settings = SessionOptimizerSettings::default();
    let opts = OptimizerOptions::from_session(&settings, OptimizerWorkerCount::UNKNOWN);
    assert!(opts.allow_cross_exchange_rf);

    settings.allow_cross_exchange_rf = Some(false);
    let opts = OptimizerOptions::from_session(&settings, OptimizerWorkerCount::UNKNOWN);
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

#[test]
fn partial_topn_switch_preserves_independent_choices_and_diagnostic_disables() {
    for value in [None, Some(true), Some(false)] {
        for disabled in [
            "SplitTopN",
            "PushTopNThroughSetOp",
            "PushTopNThroughJoin",
            "SortLimitToTopN",
            "TopNToPhysical",
        ] {
            let opts = OptimizerOptions::from_session(
                &SessionOptimizerSettings {
                    use_partial_topn: value,
                    disabled_rules: vec![disabled.to_owned()],
                    ..Default::default()
                },
                workers(3),
            );
            for rule in ["SplitTopN", "PushTopNThroughSetOp", "PushTopNThroughJoin"] {
                assert_eq!(
                    opts.is_enabled(rule),
                    value.unwrap_or(true) && disabled != rule
                );
            }
            let policy = opts.order_policy();
            assert_eq!(policy.split, opts.is_enabled("SplitTopN"));
            assert_eq!(
                policy.can_convert(Some(2), None),
                !matches!(disabled, "SortLimitToTopN" | "TopNToPhysical")
            );
            assert!(!policy.can_convert(Some(2), Some(1)));
            for independent in [
                "PushTopNThroughProject",
                "PushTopNIntoScan",
                "PushDownTopNToPreAgg",
            ] {
                assert!(opts.is_enabled(independent));
            }
        }
    }
}

#[test]
fn optimize_top_n_ranking_is_independent_of_partial_topn_and_rule_disables() {
    const RULE: &str = "RankingWindowPredicatePushdown";
    assert!(SessionOptimizerSettings::default().top_n_ranking_enabled());
    assert_eq!(
        SessionOptimizerSettings::declaration_defaults().optimize_top_n_ranking,
        Some(true)
    );
    for enabled in [true, false] {
        for disabled in [true, false] {
            let settings = SessionOptimizerSettings {
                optimize_top_n_ranking: Some(enabled),
                use_partial_topn: Some(!enabled),
                disabled_rules: if disabled { vec![RULE.into()] } else { vec![] },
                ..Default::default()
            };
            let options = OptimizerOptions::from_session(&settings, workers(3));
            assert_eq!(settings.top_n_ranking_enabled(), enabled);
            assert_eq!(options.order_policy().split, !enabled);
            assert_eq!(options.is_enabled(RULE), !disabled);
        }
    }
}

/// Eligibility for ordinary equality is semantic, independent of rule disables.
#[test]
fn filtering_semi_join_rewrite_uses_the_frozen_session() {
    use crate::optimizer::rewrite::context::{RewriteContext, unbounded_rewrite_test_control};
    use novarocks_scalar_types::DecimalOverflowPolicy;

    assert!(SessionOptimizerSettings::default().rewrite_filtering_semi_join_enabled());
    let defaults = SessionOptimizerSettings::declaration_defaults();
    assert_eq!(
        defaults.rewrite_filtering_semi_join_to_inner_join,
        Some(true)
    );
    for enabled in [true, false] {
        let settings = SessionOptimizerSettings {
            rewrite_filtering_semi_join_to_inner_join: Some(enabled),
            disabled_rules: vec!["FoldConstant".to_owned()],
            ..defaults.clone()
        };
        let context = RewriteContext::for_query_with_settings(
            settings,
            DecimalOverflowPolicy::OutputNull,
            unbounded_rewrite_test_control(),
        );
        assert!(!context.is_rule_enabled("FoldConstant"));
        assert_eq!(
            context
                .session_settings()
                .rewrite_filtering_semi_join_enabled(),
            enabled
        );
    }
}
