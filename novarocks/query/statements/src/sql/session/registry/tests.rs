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

use super::*;
use crate::session_error::QueryServiceErrorKind;
use novarocks_connector_types::{
    CatalogName, ConnectorName, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};
use std::sync::atomic::{AtomicUsize, Ordering};

fn registry() -> SessionPropertyRegistry {
    SessionPropertyRegistry::new().unwrap()
}
struct NoCatalog {
    calls: AtomicUsize,
}
impl SessionCatalogPropertyPort for NoCatalog {
    fn session_property_catalog(
        &self,
        _: &str,
    ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(SessionCatalogPropertyAdmission::Absent)
    }
}

#[test]
fn retry_policy_only_admits_none() {
    let registry = registry();
    for value in ["NONE", "none"] {
        assert!(
            registry
                .prepare_system_header("retry_policy", value)
                .is_ok()
        );
    }
    for value in ["TASK", "QUERY"] {
        assert!(matches!(
            registry.prepare_system_header("retry_policy", value),
            Err(SessionPropertyError::UnsupportedValue { .. })
        ));
    }
}

#[test]
fn header_preserves_original_text_and_projects_explicit_settings() {
    let registry = registry();
    let raw = Vec::from([
        ("enable_dynamic_filtering".into(), "TRUE".into()),
        ("task_concurrency".into(), "2".into()),
    ]);
    let inputs = registry
        .prepare_header_inputs(
            &raw,
            &NoCatalog {
                calls: AtomicUsize::new(0),
            },
        )
        .unwrap();
    assert_eq!(
        inputs.raw_system_value("enable_dynamic_filtering"),
        Some("TRUE")
    );
    assert_eq!(
        inputs.read_override("enable_dynamic_filtering"),
        Some(&SessionPropertyValue::Boolean(true))
    );
    assert_eq!(
        inputs.read_override("task_concurrency"),
        Some(&SessionPropertyValue::Integer(2))
    );
    let mut state = SessionSqlState::default();
    inputs.project_into(&mut state).unwrap();
    assert_eq!(state.execution_settings.task_concurrency(), Some(2));
    assert_eq!(
        state.optimizer_settings.enable_global_runtime_filter,
        Some(true)
    );
    let visible = registry.visible_metadata(&inputs, &[]).unwrap();
    let row = visible
        .iter()
        .find(|p| p.name == "enable_dynamic_filtering")
        .unwrap();
    assert_eq!(row.value.as_deref(), Some("TRUE"));
    assert_eq!(row.default.as_deref(), Some("true"));
    let concurrency = visible
        .iter()
        .find(|p| p.name == "task_concurrency")
        .unwrap();
    assert_eq!(concurrency.value.as_deref(), Some("2"));
    assert_eq!(concurrency.default, None);
}

#[test]
fn metadata_never_materializes_fixed_or_dynamic_defaults_into_inputs() {
    let registry = registry();
    let inputs = SessionPropertyInputs::default();
    let metadata = registry.visible_metadata(&inputs, &[]).unwrap();
    assert!(inputs.raw_values().is_empty());
    assert!(
        metadata
            .iter()
            .all(|row| row.name != "decimal_overflow_to_double")
    );
    for name in ["task_concurrency", "max_drivers_per_task"] {
        let entry = metadata.iter().find(|row| row.name == name).unwrap();
        assert_eq!(entry.default, None, "{name}");
        assert_eq!(entry.value, None, "{name}");
        assert_eq!(inputs.read_override(name), None);
    }
    let mut state = SessionSqlState::default();
    inputs.project_into(&mut state).unwrap();
    assert_eq!(state.execution_settings.query_mem_limit_bytes(), None);
    assert_eq!(state.execution_settings.task_concurrency(), None);
}

#[test]
fn strict_header_values_reject_incomplete_numbers_and_overflow() {
    let registry = registry();
    for value in ["yes", "1", "on", " true", "false "] {
        assert!(matches!(
            registry.prepare_system_header("enable_dynamic_filtering", value),
            Err(SessionPropertyError::InvalidValue { .. })
        ));
    }
    for value in ["2147483648", "1.0", "2x", " 2", ""] {
        assert!(
            registry
                .prepare_system_header("task_concurrency", value)
                .is_err(),
            "{value}"
        );
    }
    for value in ["9223372036854775808", "1_000", "2ms", " 2"] {
        assert!(
            registry
                .prepare_system_header("novarocks_global_runtime_filter_build_max_size", value)
                .is_err(),
            "{value}"
        );
    }
    for value in ["inf", "infinity", "1.0x", " 2.0"] {
        assert!(
            registry
                .prepare_system_header(
                    "novarocks_global_runtime_filter_probe_min_selectivity",
                    value
                )
                .is_err(),
            "{value}"
        );
    }
    assert_eq!(
        registry
            .prepare_system_header(
                "novarocks_global_runtime_filter_build_max_size",
                "9007199254740993"
            )
            .unwrap()
            .value(),
        &SessionPropertyValue::Bigint(9_007_199_254_740_993)
    );
}

#[test]
fn connector_pushdown_does_not_disable_local_filtering() {
    use crate::session_effects::SessionEffects;
    let registry = registry();
    let mut state = registry.new_session_sql_state();
    let baseline = state.optimizer_settings.clone();
    for (entry, updated) in assign_through_every_entry(
        &registry,
        &state,
        "allow_pushdown_into_connectors",
        &SessionPropertyValue::Boolean(false),
    ) {
        let updated = updated.unwrap();
        assert!(
            !updated.optimizer_settings.connector_pushdown_enabled(),
            "{entry}"
        );
        assert_eq!(state.optimizer_settings, baseline);
    }
    assert_eq!(baseline.allow_pushdown_into_connectors, Some(true));
    for enabled in [false, true] {
        state
            .apply_session_property_text(
                &registry,
                "allow_pushdown_into_connectors",
                &enabled.to_string(),
            )
            .unwrap();
        let settings = &state.optimizer_settings;
        assert_eq!(settings.connector_pushdown_enabled(), enabled);
        assert_eq!(
            settings.connector_static_predicate_pushdown_enabled(),
            enabled
        );
        assert_eq!(
            settings.enable_global_runtime_filter,
            baseline.enable_global_runtime_filter
        );
    }
    assert_eq!(state.optimizer_settings, baseline);
    state
        .apply_session_property_text(&registry, "allow_pushdown_into_connectors", "false")
        .unwrap();
    let parsed = novarocks_sql_parser::parser::parse_query(
        "WITH SESSION allow_pushdown_into_connectors = false SELECT 1",
    )
    .unwrap();
    let catalogs = NoCatalog {
        calls: AtomicUsize::new(0),
    };
    let property = registry
        .resolve_sql_property(&parsed.session_properties[0].name, &catalogs)
        .unwrap();
    state
        .apply_effects(&SessionEffects::reset_property(property))
        .unwrap();
    assert_eq!(state.optimizer_settings, baseline);
    assert!(state.property_inputs().raw_values().is_empty());
}

#[test]
fn join_settings_use_applied_trino_defaults_and_hide_the_worker_estimate() {
    use novarocks_sql::compiler::{JoinDistributionType, JoinReorderingStrategy};
    let registry = registry();
    let state = registry.new_session_sql_state();
    let settings = &state.optimizer_settings;
    assert_eq!(
        settings.join_reordering_strategy,
        Some(JoinReorderingStrategy::Automatic)
    );
    assert_eq!(settings.max_reordered_joins, Some(8));
    assert_eq!(
        settings.rewrite_filtering_semi_join_to_inner_join,
        Some(true)
    );
    assert_eq!(
        settings.join_distribution_type,
        Some(JoinDistributionType::Automatic)
    );
    assert_eq!(
        settings.join_max_broadcast_table_size_bytes,
        Some(100 << 20)
    );
    assert_eq!(settings.cost_estimation_worker_count, None);
    let visible = registry
        .visible_metadata(state.property_inputs(), &[])
        .unwrap();
    for (name, key, expected) in [
        (
            "rewrite_filtering_semi_join_to_inner_join",
            "optimizer.rewrite-filtering-semi-join-to-inner-join",
            "true",
        ),
        (
            "join_distribution_type",
            "join-distribution-type",
            "AUTOMATIC",
        ),
        (
            "join_max_broadcast_table_size",
            "join-max-broadcast-table-size",
            "100MB",
        ),
        (
            "join_reordering_strategy",
            "optimizer.join-reordering-strategy",
            "AUTOMATIC",
        ),
        ("max_reordered_joins", "optimizer.max-reordered-joins", "8"),
    ] {
        let property = registry
            .lookup_system(name, SessionPropertyOrigin::Header)
            .unwrap();
        assert_eq!(property.support(), SessionPropertySupport::Applied);
        assert_eq!(
            property.default_source(),
            SessionPropertyDefaultSource::Deployment(key)
        );
        let row = visible.iter().find(|row| row.name == name).unwrap();
        assert_eq!(row.default.as_deref(), Some(expected));
        assert_eq!(row.value, row.default);
        assert_eq!(state.property_inputs().read_override(name), None);
    }
    let workers = registry
        .lookup_system(
            "cost_estimation_worker_count",
            SessionPropertyOrigin::Header,
        )
        .unwrap();
    assert_eq!(workers.support(), SessionPropertySupport::Applied);
    assert_eq!(
        workers.default_source(),
        SessionPropertyDefaultSource::Product
    );
    assert_eq!(workers.default_value(), None);
    assert!(workers.hidden());
    assert!(visible.iter().all(|row| row.name != workers.name()));
}

#[test]
fn join_settings_validate_boundaries_and_preserve_the_execution_memory_boundary() {
    use novarocks_sql::compiler::{JoinDistributionType, JoinReorderingStrategy};
    let registry = registry();
    let mut state = registry.new_session_sql_state();
    for (input, expected) in [
        ("nOne", JoinReorderingStrategy::None),
        (
            "eliminate_CROSS_joins",
            JoinReorderingStrategy::EliminateCrossJoins,
        ),
        ("AuToMaTiC", JoinReorderingStrategy::Automatic),
    ] {
        state
            .apply_session_property_text(&registry, "join_reordering_strategy", input)
            .unwrap();
        assert_eq!(
            state.optimizer_settings.join_reordering_strategy,
            Some(expected)
        );
    }
    for joins in [2, 62] {
        state
            .apply_session_property_text(&registry, "max_reordered_joins", &joins.to_string())
            .unwrap();
        assert_eq!(state.optimizer_settings.max_reordered_joins, Some(joins));
    }
    for (input, expected) in [
        ("brOadcast", JoinDistributionType::Broadcast),
        ("partitioned", JoinDistributionType::Partitioned),
        ("AuToMaTiC", JoinDistributionType::Automatic),
    ] {
        state
            .apply_session_property_text(&registry, "join_distribution_type", input)
            .unwrap();
        assert_eq!(
            state.optimizer_settings.join_distribution_type,
            Some(expected)
        );
        assert_eq!(
            state
                .property_inputs()
                .raw_system_value("join_distribution_type"),
            Some(input)
        );
    }
    for (input, expected) in [
        ("0B", 0),
        ("1.5MB", 1_572_864),
        ("9223372036854775807B", i64::MAX as u64),
    ] {
        state
            .apply_session_property_text(&registry, "join_max_broadcast_table_size", input)
            .unwrap();
        assert_eq!(
            state.optimizer_settings.join_max_broadcast_table_size_bytes,
            Some(expected)
        );
    }
    for count in [1, i32::MAX] {
        state
            .apply_session_property_text(
                &registry,
                "cost_estimation_worker_count",
                &count.to_string(),
            )
            .unwrap();
        assert_eq!(
            state.optimizer_settings.cost_estimation_worker_count,
            Some(count)
        );
    }
    let before = state.optimizer_settings.clone();
    state
        .apply_session_property_text(&registry, "query_max_memory_per_node", "1B")
        .unwrap();
    assert_eq!(state.execution_settings.query_mem_limit_bytes(), Some(1));
    assert_eq!(state.optimizer_settings, before);
    for (name, invalid) in [
        (
            "rewrite_filtering_semi_join_to_inner_join",
            &["", "1", "on", " false"][..],
        ),
        ("join_distribution_type", &["", "unknown", " BROADCAST"][..]),
        (
            "join_max_broadcast_table_size",
            &["-1B", "1", "1XB", "8EB"][..],
        ),
        (
            "cost_estimation_worker_count",
            &["0", "-1", "1.5", "2147483648"][..],
        ),
        ("join_reordering_strategy", &["", "COST_BASED", " NONE"][..]),
        ("max_reordered_joins", &["1", "63", "-1", "2.5", ""][..]),
    ] {
        for text in invalid {
            assert!(
                matches!(
                    registry.prepare_system_header(name, text),
                    Err(SessionPropertyError::InvalidValue { .. })
                ),
                "{name}={text}"
            );
        }
    }
}

#[test]
fn resetting_join_settings_restores_private_deployment_defaults() {
    use crate::session_effects::SessionEffects;
    use SessionPropertyDefaultVisibility::Private;
    use novarocks_sql::compiler::{JoinDistributionType, JoinReorderingStrategy};
    let baseline = SessionPropertyBaseline::trino_defaults()
        .unwrap()
        .with_join_reordering_strategy(JoinReorderingStrategy::EliminateCrossJoins, Private)
        .with_max_reordered_joins(12, Private)
        .unwrap()
        .with_rewrite_filtering_semi_join(false, Private)
        .with_join_distribution_type(JoinDistributionType::Partitioned, Private)
        .with_join_max_broadcast_table_size("2MB", Private)
        .unwrap();
    let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
    let mut state = registry.new_session_sql_state();
    let defaults = state.optimizer_settings.clone();
    assert_eq!(
        defaults.join_distribution_type,
        Some(JoinDistributionType::Partitioned)
    );
    assert_eq!(defaults.join_max_broadcast_table_size_bytes, Some(2 << 20));
    assert_eq!(
        defaults.join_reordering_strategy,
        Some(JoinReorderingStrategy::EliminateCrossJoins)
    );
    assert_eq!(defaults.max_reordered_joins, Some(12));
    assert_eq!(
        defaults.rewrite_filtering_semi_join_to_inner_join,
        Some(false)
    );
    let overrides = [
        ("join_reordering_strategy", "NONE"),
        ("max_reordered_joins", "2"),
        ("join_distribution_type", "BROADCAST"),
        ("join_max_broadcast_table_size", "0B"),
        ("rewrite_filtering_semi_join_to_inner_join", "true"),
        ("cost_estimation_worker_count", "16"),
        ("use_partial_topn", "false"),
    ];
    for (name, value) in overrides {
        state
            .apply_session_property_text(&registry, name, value)
            .unwrap();
    }
    let visible = registry
        .visible_metadata(state.property_inputs(), &[])
        .unwrap();
    assert!(
        visible
            .iter()
            .all(|row| row.name != "cost_estimation_worker_count")
    );
    for (name, expected) in &overrides[..5] {
        let row = visible.iter().find(|row| row.name == *name).unwrap();
        assert_eq!(row.default, None);
        assert_eq!(row.value.as_deref(), Some(*expected));
    }
    let catalogs = NoCatalog {
        calls: AtomicUsize::new(0),
    };
    for (name, _) in overrides {
        let parsed =
            novarocks_sql_parser::parser::parse_query(&format!("WITH SESSION {name} = 1 SELECT 1"))
                .unwrap();
        let property = registry
            .resolve_sql_property(&parsed.session_properties[0].name, &catalogs)
            .unwrap();
        state
            .apply_effects(&SessionEffects::reset_property(property))
            .unwrap();
    }
    assert!(state.property_inputs().raw_values().is_empty());
    assert_eq!(state.optimizer_settings, defaults);
}

/// The session keeps any text. Only the query that uses it can be refused.
#[test]
fn an_execution_policy_is_looked_up_when_a_query_uses_it() {
    use crate::sql::session::ExecutionPolicy;
    use SessionPropertyDefaultVisibility::Private;

    let registry = registry();
    let mut state = registry.new_session_sql_state();
    assert_eq!(
        state.execution_settings.execution_policy(),
        Ok(ExecutionPolicy::Phased)
    );
    for (text, expected) in [
        ("all-at-once", Ok(ExecutionPolicy::AllAtOnce)),
        ("phased", Ok(ExecutionPolicy::Phased)),
        ("PHASED", Err("No execution policy PHASED")),
        ("legacy-phased", Err("No execution policy legacy-phased")),
        ("", Err("No execution policy ")),
    ] {
        state
            .apply_session_property_text(&registry, "execution_policy", text)
            .unwrap();
        assert_eq!(
            state
                .execution_settings
                .execution_policy()
                .map_err(|error| error.to_string()),
            expected.map_err(str::to_owned),
            "{text}"
        );
    }

    let baseline = SessionPropertyBaseline::trino_defaults()
        .unwrap()
        .with_execution_policy("unknown", Private);
    let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
    let mut state = registry.new_session_sql_state();
    assert!(state.execution_settings.execution_policy().is_err());
    let property = registry
        .lookup_system("execution_policy", SessionPropertyOrigin::Header)
        .unwrap();
    assert_eq!(property.support(), SessionPropertySupport::Applied);
    assert_eq!(
        property.default_source(),
        SessionPropertyDefaultSource::Deployment("query.execution-policy")
    );
    let visible = registry
        .visible_metadata(state.property_inputs(), &[])
        .unwrap();
    let row = visible
        .iter()
        .find(|row| row.name == "execution_policy")
        .unwrap();
    assert_eq!(row.default, None);
    state
        .apply_session_property_text(&registry, "execution_policy", "all-at-once")
        .unwrap();
    assert_eq!(
        state.execution_settings.execution_policy(),
        Ok(ExecutionPolicy::AllAtOnce)
    );
}

/// Apply one property through each entry that accepts a session value.
fn assign_through_every_entry(
    registry: &SessionPropertyRegistry,
    original: &SessionSqlState,
    name: &str,
    value: &SessionPropertyValue,
) -> [(&'static str, Result<SessionSqlState, QueryServiceError>); 3] {
    use crate::session_effects::SessionEffects;
    use crate::sql::session::session_property_error;
    use arrow::array::{ArrayRef, BooleanArray, Int32Array, StringArray};
    use novarocks_scalar_types::FunctionValueType;

    let catalogs = NoCatalog {
        calls: AtomicUsize::new(0),
    };
    let array: ArrayRef = match value {
        SessionPropertyValue::Boolean(value) => Arc::new(BooleanArray::from(vec![*value])),
        SessionPropertyValue::Integer(value) => Arc::new(Int32Array::from(vec![*value])),
        SessionPropertyValue::Varchar(value) => Arc::new(StringArray::from(vec![value.as_str()])),
        _ => panic!("unexpected fixture value"),
    };
    let ty = FunctionValueType::new(array.data_type().clone(), false);
    let constant = constant_pool(array, ty).value(0).unwrap();
    let source = format!("WITH SESSION {name} = 1 SELECT 1");
    let query = novarocks_sql_parser::parser::parse_query(&source).unwrap();

    let set = registry
        .resolve_sql_property(&query.session_properties[0].name, &catalogs)
        .unwrap()
        .validate_sql_value(&constant, &ConstantControl(None))
        .map_err(session_property_error)
        .and_then(|property| {
            let mut state = original.clone();
            state.apply_effects(&SessionEffects::property(property))?;
            Ok(state)
        });
    let header = registry
        .prepare_header_inputs(&[(name.into(), value.render().unwrap())], &catalogs)
        .map_err(session_property_error)
        .map(|inputs| {
            let mut state = original.clone();
            inputs.project_into(&mut state).unwrap();
            state.property_inputs = inputs;
            state
        });
    let with_session = registry.prepare_query_session(
        &source,
        &query.session_properties,
        original,
        &catalogs,
        &ConstantControl(None),
        |_, _, _| Ok(constant.clone()),
    );
    [
        ("SET", set),
        ("header", header),
        ("WITH SESSION", with_session),
    ]
}

#[test]
fn partial_topn_is_hidden_applied_and_statement_local() {
    let registry = registry();
    let original = registry.new_session_sql_state();
    let name = "use_partial_topn";
    let property = registry
        .lookup_system(name, SessionPropertyOrigin::Header)
        .unwrap();
    assert_eq!(property.support(), SessionPropertySupport::Applied);
    assert!(property.hidden());
    assert_eq!(
        property.default_value(),
        Some(&SessionPropertyValue::Boolean(true))
    );
    assert!(registry.prepare_system_header(name, "1").is_err());
    let invalid = [
        (name.into(), "false".into()),
        ("cost_estimation_worker_count".into(), "0".into()),
    ];
    assert!(
        registry
            .prepare_header_inputs(
                &invalid,
                &NoCatalog {
                    calls: AtomicUsize::new(0)
                }
            )
            .is_err()
    );
    assert_eq!(original.property_inputs().read_override(name), None);
    for (entry, result) in assign_through_every_entry(
        &registry,
        &original,
        name,
        &SessionPropertyValue::Boolean(false),
    ) {
        let state = result.unwrap();
        assert_eq!(
            state.optimizer_settings.use_partial_topn,
            Some(false),
            "{entry}"
        );
        let [_, _, (_, override_result)] = assign_through_every_entry(
            &registry,
            &state,
            name,
            &SessionPropertyValue::Boolean(true),
        );
        assert_eq!(
            override_result.unwrap().optimizer_settings.use_partial_topn,
            Some(true)
        );
        assert_eq!(state.optimizer_settings.use_partial_topn, Some(false));
    }
    assert!(original.optimizer_settings.use_partial_topn.unwrap_or(true));
}

#[test]
fn skip_redundant_sort_is_visible_and_restores_its_deployment_default() {
    planner_switch_is_visible_and_restores_its_deployment_default(
        "skip_redundant_sort",
        "optimizer.skip-redundant-sort",
        SessionPropertyBaseline::with_skip_redundant_sort,
        |state| state.optimizer_settings.skip_redundant_sort,
    );
}

#[test]
fn metadata_queries_are_opt_in_and_reset_to_the_deployed_setting() {
    use crate::session_effects::SessionEffects;
    let key = "optimize_metadata_queries";
    let defaults = registry();
    let original = defaults.new_session_sql_state();
    assert_eq!(
        original.optimizer_settings.optimize_metadata_queries,
        Some(false)
    );
    for (entry, state) in assign_through_every_entry(
        &defaults,
        &original,
        key,
        &SessionPropertyValue::Boolean(true),
    ) {
        assert_eq!(
            state.unwrap().optimizer_settings.optimize_metadata_queries,
            Some(true),
            "{entry}"
        );
    }

    let baseline = SessionPropertyBaseline::trino_defaults()
        .unwrap()
        .with_optimize_metadata_queries(true, SessionPropertyDefaultVisibility::Public);
    let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
    let mut state = registry.new_session_sql_state();
    state
        .apply_session_property_text(&registry, key, "false")
        .unwrap();
    let row = registry
        .visible_metadata(state.property_inputs(), &[])
        .unwrap()
        .into_iter()
        .find(|r| r.name == key)
        .unwrap();
    assert_eq!(
        (row.value, row.default),
        (Some("false".into()), Some("true".into()))
    );
    let query = novarocks_sql_parser::parser::parse_query(
        "WITH SESSION optimize_metadata_queries = true SELECT 1",
    )
    .unwrap();
    let property = registry
        .resolve_sql_property(
            &query.session_properties[0].name,
            &NoCatalog {
                calls: AtomicUsize::new(0),
            },
        )
        .unwrap();
    state
        .apply_effects(&SessionEffects::reset_property(property))
        .unwrap();
    assert_eq!(
        state.optimizer_settings.optimize_metadata_queries,
        Some(true)
    );
}

#[test]
fn optimize_top_n_ranking_is_visible_and_restores_its_deployment_default() {
    planner_switch_is_visible_and_restores_its_deployment_default(
        "optimize_top_n_ranking",
        "optimizer.optimize-top-n-ranking",
        SessionPropertyBaseline::with_optimize_top_n_ranking,
        |state| state.optimizer_settings.optimize_top_n_ranking,
    );
}

#[test]
fn distributed_sort_is_visible_and_restores_its_deployment_default() {
    planner_switch_is_visible_and_restores_its_deployment_default(
        "distributed_sort",
        "distributed-sort",
        SessionPropertyBaseline::with_distributed_sort,
        |state| state.optimizer_settings.distributed_sort,
    );
}

fn planner_switch_is_visible_and_restores_its_deployment_default(
    name: &'static str,
    key: &'static str,
    configure: fn(
        SessionPropertyBaseline,
        bool,
        SessionPropertyDefaultVisibility,
    ) -> SessionPropertyBaseline,
    setting: fn(&SessionSqlState) -> Option<bool>,
) {
    use crate::session_effects::SessionEffects;
    use SessionPropertyDefaultVisibility::{Private, Public};
    let shown = |registry: &SessionPropertyRegistry, state: &SessionSqlState| {
        let row = registry
            .visible_metadata(state.property_inputs(), &[])
            .unwrap()
            .into_iter()
            .find(|row| row.name == name)
            .unwrap();
        (row.value, row.default)
    };
    let defaults = registry();
    let state = defaults.new_session_sql_state();
    assert_eq!(setting(&state), Some(true));
    assert_eq!(
        shown(&defaults, &state),
        (Some("true".into()), Some("true".into()))
    );

    for (visibility, default) in [(Public, Some("false".to_owned())), (Private, None)] {
        let baseline = configure(
            SessionPropertyBaseline::trino_defaults().unwrap(),
            false,
            visibility,
        );
        let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
        let property = registry
            .lookup_system(name, SessionPropertyOrigin::Header)
            .unwrap();
        assert_eq!(property.support(), SessionPropertySupport::Applied);
        assert!(!property.hidden());
        assert_eq!(
            property.default_source(),
            SessionPropertyDefaultSource::Deployment(key)
        );
        let original = registry.new_session_sql_state();
        assert_eq!(setting(&original), Some(false));
        assert_eq!(shown(&registry, &original).1, default);

        for (entry, state) in assign_through_every_entry(
            &registry,
            &original,
            name,
            &SessionPropertyValue::Boolean(true),
        ) {
            let state = state.unwrap();
            assert_eq!(setting(&state), Some(true), "{entry}");
            assert_eq!(
                shown(&registry, &state),
                (Some("true".into()), default.clone()),
                "{entry}"
            );
            let [_, _, (_, statement)] = assign_through_every_entry(
                &registry,
                &state,
                name,
                &SessionPropertyValue::Boolean(false),
            );
            assert_eq!(setting(&statement.unwrap()), Some(false));
            assert_eq!(setting(&state), Some(true));
        }

        let catalogs = NoCatalog {
            calls: AtomicUsize::new(0),
        };
        // One invalid value rejects the whole batch.
        assert!(
            registry
                .prepare_header_inputs(
                    &[
                        (name.into(), "true".into()),
                        ("cost_estimation_worker_count".into(), "0".into()),
                    ],
                    &catalogs,
                )
                .is_err()
        );
        for invalid in ["1", "yes", ""] {
            assert!(
                matches!(
                    registry.prepare_system_header(name, invalid),
                    Err(SessionPropertyError::InvalidValue { .. })
                ),
                "{invalid}"
            );
        }

        let mut state = registry.new_session_sql_state();
        for (name, value) in [(name, "true"), ("use_partial_topn", "false")] {
            state
                .apply_session_property_text(&registry, name, value)
                .unwrap();
        }
        let parsed =
            novarocks_sql_parser::parser::parse_query(&format!("WITH SESSION {name} = 1 SELECT 1"))
                .unwrap();
        let property = registry
            .resolve_sql_property(&parsed.session_properties[0].name, &catalogs)
            .unwrap();
        state
            .apply_effects(&SessionEffects::reset_property(property))
            .unwrap();
        assert_eq!(setting(&state), Some(false));
        assert_eq!(state.optimizer_settings.use_partial_topn, Some(false));
    }
}

#[test]
fn query_priority_preserves_signed_values_and_explicit_equal_assignments() {
    let registry = registry();
    let mut original = registry.new_session_sql_state();
    let property = registry
        .lookup_system("query_priority", SessionPropertyOrigin::Header)
        .unwrap();
    assert_eq!(property.support(), SessionPropertySupport::Applied);
    assert_eq!(
        property.default_value(),
        Some(&SessionPropertyValue::Integer(1))
    );
    assert!(!property.hidden());
    assert_eq!(
        original.property_inputs().query_priority().unwrap(),
        QueryPriority {
            value: 1,
            origin: PriorityOrigin::Default
        }
    );
    original
        .apply_session_property_text(&registry, "query_priority", "3")
        .unwrap();
    for value in [i32::MIN, -1, 0, 1, 3, i32::MAX] {
        for (entry, state) in assign_through_every_entry(
            &registry,
            &original,
            "query_priority",
            &SessionPropertyValue::Integer(value),
        ) {
            let origin = if entry == "WITH SESSION" {
                PriorityOrigin::Statement
            } else {
                PriorityOrigin::Session
            };
            assert_eq!(
                state.unwrap().property_inputs().query_priority().unwrap(),
                QueryPriority { value, origin },
                "{entry}={value}"
            );
        }
    }
    for raw in ["bad", "2147483648", "-2147483649"] {
        let error = original
            .apply_session_property_text(&registry, "query_priority", raw)
            .unwrap_err();
        let crate::session_value::StatementSessionError::Service(error) = error else {
            panic!("expected invalid session property");
        };
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_session_property"
        );
    }
    assert_eq!(
        original.property_inputs().query_priority().unwrap(),
        QueryPriority {
            value: 3,
            origin: PriorityOrigin::Session
        }
    );
}

#[test]
fn join_settings_agree_through_every_entry() {
    use novarocks_sql::compiler::{
        JoinDistributionType, JoinReorderingStrategy, SessionOptimizerSettings,
    };
    let registry = registry();
    let original = registry.new_session_sql_state();
    for (name, value, expected) in [
        (
            "rewrite_filtering_semi_join_to_inner_join",
            SessionPropertyValue::Boolean(false),
            SessionOptimizerSettings {
                rewrite_filtering_semi_join_to_inner_join: Some(false),
                ..original.optimizer_settings.clone()
            },
        ),
        (
            "join_distribution_type",
            SessionPropertyValue::Varchar("PARTITIONED".into()),
            SessionOptimizerSettings {
                join_distribution_type: Some(JoinDistributionType::Partitioned),
                ..original.optimizer_settings.clone()
            },
        ),
        (
            "join_max_broadcast_table_size",
            SessionPropertyValue::Varchar("2MB".into()),
            SessionOptimizerSettings {
                join_max_broadcast_table_size_bytes: Some(2 << 20),
                ..original.optimizer_settings.clone()
            },
        ),
        (
            "join_reordering_strategy",
            SessionPropertyValue::Varchar("eliminate_cross_joins".into()),
            SessionOptimizerSettings {
                join_reordering_strategy: Some(JoinReorderingStrategy::EliminateCrossJoins),
                ..original.optimizer_settings.clone()
            },
        ),
        (
            "max_reordered_joins",
            SessionPropertyValue::Integer(3),
            SessionOptimizerSettings {
                max_reordered_joins: Some(3),
                ..original.optimizer_settings.clone()
            },
        ),
    ] {
        for (entry, state) in assign_through_every_entry(&registry, &original, name, &value) {
            let state = state.unwrap();
            assert_eq!(state.optimizer_settings, expected, "{entry}");
            let shown = registry
                .visible_metadata(state.property_inputs(), &[])
                .unwrap()
                .into_iter()
                .find(|row| row.name == name)
                .unwrap();
            assert_eq!(shown.value, Some(value.render().unwrap()), "{entry}");
            assert_eq!(original.property_inputs().read_override(name), None);
        }
    }
}

/// Observe the statement's optimizer projection separately from the connection's.
#[test]
fn filtering_semi_join_override_is_statement_local() {
    let name = "rewrite_filtering_semi_join_to_inner_join";
    let registry = registry();
    let mut connection = registry.new_session_sql_state();
    connection
        .apply_session_property_text(&registry, name, "false")
        .unwrap();
    let [_, _, (_, statement)] = assign_through_every_entry(
        &registry,
        &connection,
        name,
        &SessionPropertyValue::Boolean(true),
    );
    let (_, _, _, settings, _, _) = statement.unwrap().into_query_attempt_inputs();
    assert_eq!(
        settings.rewrite_filtering_semi_join_to_inner_join,
        Some(true)
    );
    let (_, _, _, settings, _, _) = connection.into_query_attempt_inputs();
    assert_eq!(
        settings.rewrite_filtering_semi_join_to_inner_join,
        Some(false)
    );
}

#[test]
fn disabled_optimizer_rules_are_registered_names_through_every_entry() {
    const NAME: &str = "novarocks_disable_optimizer_rules";
    let registry = registry();
    let mut original = registry.new_session_sql_state();
    original
        .apply_session_property_text(&registry, NAME, "FoldConstant")
        .unwrap();
    for (text, expected) in [
        ("JoinCommutativity", &["JoinCommutativity"][..]),
        (
            " PushDownPredicateScan ,\tCommonSubexpressionReuse ",
            &["PushDownPredicateScan", "CommonSubexpressionReuse"][..],
        ),
        (
            "ChooseHashJoinBuildSide, JoinToHashJoin",
            &["ChooseHashJoinBuildSide", "JoinToHashJoin"][..],
        ),
        ("", &[][..]),
        ("  ", &[][..]),
    ] {
        let value = SessionPropertyValue::Varchar(text.into());
        for (entry, state) in assign_through_every_entry(&registry, &original, NAME, &value) {
            assert_eq!(
                state.unwrap().optimizer_settings.disabled_rules,
                expected,
                "{entry}={text:?}"
            );
        }
    }
    for text in [
        "NoSuchRule",
        "JoinCommutativity, NoSuchRule",
        "joincommutativity",
    ] {
        let value = SessionPropertyValue::Varchar(text.into());
        for (entry, state) in assign_through_every_entry(&registry, &original, NAME, &value) {
            let error = state.err().expect("an unregistered rule is refused");
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.admit.invalid_session_property",
                "{entry}={text:?}"
            );
        }
        // The registered name in a mixed list must not take effect either.
        assert!(
            original
                .apply_session_property_text(&registry, NAME, text)
                .is_err()
        );
        assert_eq!(original.optimizer_settings.disabled_rules, ["FoldConstant"]);
        assert_eq!(
            original.property_inputs().raw_system_value(NAME),
            Some("FoldConstant")
        );
    }
}

#[test]
fn configured_baseline_preserves_explicit_zero_and_reset_restores_deployment() {
    use crate::session_effects::SessionEffects;
    let baseline = SessionPropertyBaseline::new(parse_duration("1600ms").unwrap(), 3, false)
        .unwrap()
        .with_default_visibility(
            SessionPropertyDefaultVisibility::Private,
            SessionPropertyDefaultVisibility::Public,
            SessionPropertyDefaultVisibility::Public,
        );
    let registry = SessionPropertyRegistry::with_configured_baseline(Vec::new(), baseline).unwrap();
    let catalogs = NoCatalog {
        calls: AtomicUsize::new(0),
    };
    let mut state = registry.new_session_sql_state();
    assert_eq!(
        state.execution_settings().query_max_run_time(),
        Some(Duration::from_millis(1600))
    );
    assert_eq!(state.sql_semantics().recursive_cte_max_depth(), Some(3));
    assert_eq!(
        state.optimizer_settings.enable_global_runtime_filter,
        Some(false)
    );
    assert_eq!(state.execution_settings().query_mem_limit_bytes(), None);
    assert!(state.property_inputs().raw_values().is_empty());
    let row = |state: &SessionSqlState, name| {
        registry
            .visible_metadata(state.property_inputs(), &[])
            .unwrap()
            .into_iter()
            .find(|row| row.name == name)
            .unwrap()
    };
    assert_eq!(row(&state, "query_max_run_time").default, None);
    assert_eq!(
        row(&state, "max_recursion_depth").default.as_deref(),
        Some("3")
    );
    state
        .apply_session_property_text(&registry, "query_max_run_time", "499us")
        .unwrap();
    state
        .apply_session_property_text(&registry, "query_max_memory_per_node", "0B")
        .unwrap();
    state
        .apply_session_property_text(&registry, "max_recursion_depth", "2")
        .unwrap();
    assert_eq!(
        state.execution_settings().query_max_run_time(),
        Some(Duration::ZERO)
    );
    assert_eq!(state.execution_settings().query_mem_limit_bytes(), Some(0));
    assert_eq!(
        row(&state, "query_max_run_time").value.as_deref(),
        Some("499us")
    );
    assert!(
        registry
            .visible_metadata(state.property_inputs(), &[])
            .unwrap()
            .iter()
            .all(|row| row.name != "query_max_memory_per_node")
    );
    for name in [
        "query_max_run_time",
        "query_max_memory_per_node",
        "max_recursion_depth",
    ] {
        let parsed =
            novarocks_sql_parser::parser::parse_query(&format!("WITH SESSION {name} = 1 SELECT 1"))
                .unwrap();
        let property = registry
            .resolve_sql_property(&parsed.session_properties[0].name, &catalogs)
            .unwrap();
        state
            .apply_effects(&SessionEffects::reset_property(property))
            .unwrap();
    }
    assert_eq!(
        state.execution_settings().query_max_run_time(),
        Some(Duration::from_millis(1600))
    );
    assert_eq!(state.execution_settings().query_mem_limit_bytes(), None);
    assert_eq!(state.sql_semantics().recursive_cte_max_depth(), Some(3));
    assert_eq!(catalogs.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn worker_wait_settings_override_the_deployment_and_refuse_less_than_one_worker() {
    use crate::statement_workers::WorkerWaitPolicy;
    use std::num::NonZeroU32;

    let policy = |required, max_wait| {
        WorkerWaitPolicy::new(
            NonZeroU32::new(required).unwrap(),
            parse_duration(max_wait).unwrap(),
        )
        .unwrap()
    };
    let defaults = |registry: &SessionPropertyRegistry| {
        let rows = registry
            .visible_metadata(&SessionPropertyInputs::default(), &[])
            .unwrap();
        ["required_workers_count", "required_workers_max_wait_time"].map(|name| {
            let row = rows.iter().find(|row| row.name == name).unwrap();
            row.default.clone().unwrap()
        })
    };
    assert_eq!(defaults(&registry()), ["1", "5.00m"]);
    assert_eq!(
        *registry()
            .new_session_sql_state()
            .execution_settings()
            .worker_wait(),
        policy(1, "5m")
    );

    let public = SessionPropertyDefaultVisibility::Public;
    let baseline = SessionPropertyBaseline::trino_defaults()
        .unwrap()
        .with_required_workers(NonZeroU32::new(3).unwrap(), public)
        .with_required_workers_max_wait(parse_duration("90s").unwrap(), public)
        .unwrap();
    let registry = SessionPropertyRegistry::with_configured_baseline(Vec::new(), baseline).unwrap();
    assert_eq!(defaults(&registry), ["3", "90.00s"]);
    let mut state = registry.new_session_sql_state();
    assert_eq!(*state.execution_settings().worker_wait(), policy(3, "90s"));

    for (name, value) in [
        ("required_workers_count", "0"),
        ("required_workers_count", "-1"),
        ("required_workers_count", "2147483648"),
        ("required_workers_max_wait_time", "-1s"),
        ("required_workers_max_wait_time", "5"),
        ("required_workers_max_wait_time", "1e25d"),
    ] {
        assert!(
            state
                .apply_session_property_text(&registry, name, value)
                .is_err(),
            "{name}={value}"
        );
    }
    assert_eq!(*state.execution_settings().worker_wait(), policy(3, "90s"));

    state
        .apply_session_property_text(&registry, "required_workers_max_wait_time", "0s")
        .unwrap();
    assert_eq!(*state.execution_settings().worker_wait(), policy(3, "0s"));
    state
        .apply_session_property_text(&registry, "required_workers_count", "2")
        .unwrap();
    assert_eq!(*state.execution_settings().worker_wait(), policy(2, "0s"));
}

#[test]
fn planning_time_limit_keeps_the_original_text_and_resets_to_the_deployment() {
    use crate::session_effects::SessionEffects;

    let baseline = SessionPropertyBaseline::trino_defaults()
        .unwrap()
        .with_query_max_planning_time(
            parse_duration("90s").unwrap(),
            SessionPropertyDefaultVisibility::Public,
        )
        .unwrap();
    let registry = SessionPropertyRegistry::with_configured_baseline(Vec::new(), baseline).unwrap();
    let catalogs = NoCatalog {
        calls: AtomicUsize::new(0),
    };
    let mut state = registry.new_session_sql_state();
    let limit = |state: &SessionSqlState| {
        let limit = state
            .execution_settings()
            .query_max_planning_time()
            .unwrap();
        (limit.duration(), limit.to_string())
    };
    let deployment = (Duration::from_secs(90), "90.00s".to_owned());
    assert_eq!(limit(&state), deployment);
    let row = registry
        .visible_metadata(state.property_inputs(), &[])
        .unwrap()
        .into_iter()
        .find(|row| row.name == "query_max_planning_time")
        .unwrap();
    assert_eq!(row.default.as_deref(), Some("90.00s"));

    state
        .apply_session_property_text(&registry, "query_max_planning_time", "1500us")
        .unwrap();
    assert_eq!(
        limit(&state),
        (Duration::from_millis(2), "1500.00us".to_owned())
    );
    assert!(
        state
            .apply_session_property_text(&registry, "query_max_planning_time", "-1s")
            .is_err()
    );
    let parsed = novarocks_sql_parser::parser::parse_query(
        "WITH SESSION query_max_planning_time = 1 SELECT 1",
    )
    .unwrap();
    let property = registry
        .resolve_sql_property(&parsed.session_properties[0].name, &catalogs)
        .unwrap();
    state
        .apply_effects(&SessionEffects::reset_property(property))
        .unwrap();
    assert_eq!(limit(&state), deployment);

    let trino = SessionPropertyRegistry::with_configured_baseline(
        Vec::new(),
        SessionPropertyBaseline::trino_defaults().unwrap(),
    )
    .unwrap();
    assert_eq!(
        limit(&trino.new_session_sql_state()),
        (Duration::from_secs(600), "10.00m".to_owned())
    );
}

#[test]
fn cluster_memory_overrides_are_independent_and_reset_to_the_original_deployment() {
    use super::super::ClusterMemoryLimits;
    use crate::session_effects::SessionEffects;
    use SessionPropertyDefaultVisibility::{Private, Public};

    let deployment = ClusterMemoryLimits {
        user_bytes: 10 << 30,
        total_bytes: 18 << 30,
    };
    let baseline = SessionPropertyBaseline::trino_defaults()
        .unwrap()
        .with_cluster_memory(deployment, Private, Public);
    let [user, total] = declarations::cluster_memory_properties(&baseline).unwrap();
    assert!(user.hidden() && total.hidden());
    assert_eq!(user.default_value(), None);
    assert_eq!(
        total.default_value(),
        Some(&SessionPropertyValue::Varchar("19327352832B".into()))
    );
    let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
    let mut state = registry.new_session_sql_state();
    let limits = |state: &SessionSqlState| state.execution_settings().cluster_memory_limits();
    assert_eq!(limits(&state), deployment);
    assert!(state.property_inputs().raw_values().is_empty());
    let user = "query_max_memory";
    let total = "query_max_total_memory";
    for (name, text, expected_user, expected_total) in [
        (total, "3GB", 10_u64, 3_u64),
        (user, "0B", 0, 3),
        (user, "8GB", 8, 3),
        (total, "19GB", 8, 18),
        (user, "11GB", 10, 18),
        (total, "1GB", 10, 1),
    ] {
        state
            .apply_session_property_text(&registry, name, text)
            .unwrap();
        assert_eq!(state.property_inputs().raw_system_value(name), Some(text));
        assert_eq!(limits(&state).user_bytes, expected_user << 30);
        assert_eq!(limits(&state).total_bytes, expected_total << 30);
    }
    let frozen = limits(&state);
    let parsed = novarocks_sql_parser::parser::parse_query(
        "WITH SESSION query_max_total_memory = '1GB' SELECT 1",
    )
    .unwrap();
    let property = registry
        .resolve_sql_property(
            &parsed.session_properties[0].name,
            &NoCatalog {
                calls: AtomicUsize::new(0),
            },
        )
        .unwrap();
    state
        .apply_effects(&SessionEffects::reset_property(property))
        .unwrap();
    assert_eq!(limits(&state), deployment);
    assert_eq!(frozen.total_bytes, 1 << 30);
    assert_eq!(state.property_inputs().raw_system_value(user), Some("11GB"));
    assert_eq!(state.property_inputs().raw_system_value(total), None);
}

#[test]
fn task_requests_remain_explicit_even_when_they_match_the_coordinator_default() {
    use crate::service::query_options_from_session_settings;
    use crate::session_effects::SessionEffects;
    use SessionPropertyDefaultVisibility::{Private, Public};
    let catalogs = NoCatalog {
        calls: AtomicUsize::new(0),
    };
    for visibility in [Public, Private] {
        let baseline = SessionPropertyBaseline::trino_defaults()
            .unwrap()
            .with_task_concurrency(4, visibility);
        let registry = SessionPropertyRegistry::with_configured_baseline(vec![], baseline).unwrap();
        let original = registry.new_session_sql_state();
        let defaults = query_options_from_session_settings(original.execution_settings());
        assert_eq!(defaults.coordinator_task_concurrency, Some(4));
        assert_eq!(defaults.task_concurrency, None);
        assert_eq!(defaults.max_drivers_per_task, None);
        for (name, value) in [("task_concurrency", 4), ("max_drivers_per_task", 3)] {
            let declaration = registry
                .lookup_system(name, SessionPropertyOrigin::Header)
                .unwrap();
            assert_eq!(declaration.support(), SessionPropertySupport::Applied);
            let expected = (name == "task_concurrency" && visibility == Public).then_some("4");
            let parsed = novarocks_sql_parser::parser::parse_query(&format!(
                "WITH SESSION {name} = {value} SELECT 1"
            ))
            .unwrap();
            let property = registry
                .resolve_sql_property(&parsed.session_properties[0].name, &catalogs)
                .unwrap();
            let reset = SessionEffects::reset_property(property);
            let value = SessionPropertyValue::Integer(value);
            for (entry, result) in assign_through_every_entry(&registry, &original, name, &value) {
                let mut state = result.unwrap();
                let options = query_options_from_session_settings(state.execution_settings());
                assert_eq!(options.coordinator_task_concurrency, Some(4));
                assert_eq!(
                    options.task_concurrency,
                    (name == "task_concurrency").then_some(4)
                );
                assert_eq!(
                    options.max_drivers_per_task,
                    (name == "max_drivers_per_task").then_some(3)
                );
                let visible = registry
                    .visible_metadata(state.property_inputs(), &[])
                    .unwrap();
                let row = visible.iter().find(|row| row.name == name).unwrap();
                assert_eq!(row.default.as_deref(), expected);
                assert_eq!(row.value, Some(value.render().unwrap()), "{entry}");
                state.apply_effects(&reset).unwrap();
                assert_eq!(state.execution_settings(), original.execution_settings());
                assert_eq!(state.property_inputs().read_override(name), None);
            }
        }
    }
}

#[test]
fn concurrency_and_scan_requests_have_distinct_integer_domains() {
    let registry = registry();
    let original = registry.new_session_sql_state();
    for (name, valid, invalid) in [
        ("task_concurrency", [1, 2, 1 << 30], [0, -1, 3]),
        ("max_drivers_per_task", [1, 3, i32::MAX], [0, -1, i32::MIN]),
    ] {
        assert!(registry.prepare_system_header(name, "2147483648").is_err());
        for number in valid.into_iter().chain(invalid) {
            let value = SessionPropertyValue::Integer(number);
            for (entry, result) in assign_through_every_entry(&registry, &original, name, &value) {
                assert_eq!(
                    result.is_ok(),
                    valid.contains(&number),
                    "{entry} {name}={number}"
                );
            }
        }
    }
}

#[test]
fn configured_session_metadata_distinguishes_tuning_and_unsupported_requirements() {
    let baseline = SessionPropertyBaseline::new(parse_duration("100d").unwrap(), 10, true).unwrap();
    let registry = SessionPropertyRegistry::with_configured_baseline(Vec::new(), baseline).unwrap();
    let mut state = registry.new_session_sql_state();
    let original = state.execution_settings().clone();
    let settings = [
        ("initial_splits_per_node", "0"),
        ("split_concurrency_adjustment_interval", "0ms"),
    ];
    for (name, value) in settings {
        state
            .apply_session_property_text(&registry, name, value)
            .unwrap();
    }
    assert_eq!(state.execution_settings(), &original);
    let visible = registry
        .visible_metadata(state.property_inputs(), &[])
        .unwrap();
    for (name, value) in settings {
        let tuning = visible.iter().find(|entry| entry.name == name).unwrap();
        assert_eq!(tuning.value.as_deref(), Some(value));
        assert_eq!(tuning.default, None);
        assert!(
            tuning
                .description
                .contains("Accepted without execution effect")
        );
    }
    let unsupported = visible
        .iter()
        .find(|entry| entry.name == "query_max_execution_time")
        .unwrap();
    assert_eq!(unsupported.value, None);
    assert_eq!(unsupported.default, None);
    assert!(unsupported.description.contains("Unsupported"));
    for (name, value, expected) in [
        (
            "task_concurrency",
            "3",
            "sql.admit.invalid_session_property",
        ),
        (
            "split_concurrency_adjustment_interval",
            "1",
            "sql.admit.invalid_session_property",
        ),
        (
            "query_max_execution_time",
            "1",
            "sql.admit.invalid_session_property",
        ),
        (
            "query_max_execution_time",
            "1s",
            "sql.admit.unsupported_session_property",
        ),
        (
            "allow_unsafe_pushdown",
            "true",
            "sql.admit.unsupported_session_property",
        ),
        (
            "legacy_varchar_to_char_coercion",
            "true",
            "sql.admit.unsupported_session_property",
        ),
        (
            "spooling_initial_segment_size",
            "1MB",
            "sql.admit.invalid_session_property",
        ),
        ("no_such_key", "1", "sql.admit.invalid_session_property"),
    ] {
        let error = state
            .apply_session_property_text(&registry, name, value)
            .unwrap_err();
        let crate::session_value::StatementSessionError::Service(error) = error else {
            panic!("property error");
        };
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            expected,
            "{name}"
        );
    }
}

#[test]
fn schema_array_validates_the_selected_sql_constant_and_json_elements() {
    use arrow::array::{Array, ListBuilder, StringBuilder};
    use novarocks_scalar_types::FunctionValueType;

    let baseline = SessionPropertyBaseline::new(parse_duration("100d").unwrap(), 10, true).unwrap();
    let iceberg = ConnectorName::parse("iceberg").unwrap();
    let registry = SessionPropertyRegistry::with_configured_baseline(
        vec![Arc::new(EmptyCatalogPropertyDeclarationFactory::new(
            iceberg.clone(),
        ))],
        baseline,
    )
    .unwrap();
    let mut identity = identity("lake", 1);
    identity.connector_name = iceberg;
    let lake = registry
        .bind_catalog_with_defaults("lake", identity, &Default::default())
        .unwrap();
    let name = "query_partition_filter_required_schemas";

    let mut builder = ListBuilder::new(StringBuilder::new());
    builder.values().append_value("Sales");
    builder.append(true);
    builder.append(true);
    builder.values().append_null();
    builder.append(true);
    let array = builder.finish();
    let ty = array.data_type().clone();
    let pool = constant_pool(Arc::new(array), FunctionValueType::new(ty, false));
    let empty = lake
        .lookup_sql(name)
        .unwrap()
        .validate_value(&pool.value(1).unwrap(), &ConstantControl(None))
        .unwrap();
    assert_eq!(empty.constant_source().unwrap().ordinal(), 1);
    assert_eq!(empty.raw_value(), "[]");
    assert_eq!(
        empty.value(),
        lake.prepare_header("lake", name, "[]").unwrap().value()
    );
    for invalid in ["[null]", r#"[""]"#, "[42]", r#""Sales""#] {
        assert!(
            matches!(
                lake.prepare_header("lake", name, invalid),
                Err(SessionPropertyError::InvalidValue { .. })
            ),
            "{invalid}"
        );
    }
    assert!(matches!(
        lake.lookup_sql(name)
            .unwrap()
            .validate_value(&pool.value(2).unwrap(), &ConstantControl(None)),
        Err(SessionPropertyError::InvalidValue { .. })
    ));
    let header = lake
        .prepare_header("lake", name, r#"["Sales","sales"]"#)
        .unwrap();
    let sql = lake
        .lookup_sql(name)
        .unwrap()
        .validate_value(&pool.value(0).unwrap(), &ConstantControl(None))
        .unwrap();
    assert_eq!(
        header.value(),
        &SessionPropertyValue::ArrayVarchar(vec![Some("sales".into())])
    );
    assert_eq!(header.value(), sql.value());
}

#[test]
fn sql_effect_rendering_roundtrips_without_normalizing_varchar() {
    let registry = registry();
    for (number, text) in [
        (2.0, "2.0"),
        (2.5, "2.5"),
        (1e10, "1.0E10"),
        (-0.0, "-0.0"),
        (f64::INFINITY, "Infinity"),
        (f64::NEG_INFINITY, "-Infinity"),
    ] {
        let effect = registry
            .prepare_sql(
                "novarocks_global_runtime_filter_probe_min_selectivity",
                SessionPropertyValue::Double(number),
            )
            .unwrap();
        assert_eq!(effect.raw_value(), text);
        let replay = registry
            .prepare_system_header(effect.name(), effect.raw_value())
            .unwrap();
        let SessionPropertyValue::Double(actual) = replay.value() else {
            panic!("double declaration");
        };
        assert_eq!(actual.to_bits(), number.to_bits());
    }
    let nan = registry
        .prepare_sql(
            "novarocks_global_runtime_filter_probe_min_selectivity",
            SessionPropertyValue::Double(f64::NAN),
        )
        .unwrap();
    assert_eq!(nan.raw_value(), "NaN");
    assert!(
        matches!(registry.prepare_system_header(nan.name(), nan.raw_value()).unwrap().value(), SessionPropertyValue::Double(value) if value.is_nan())
    );
    let text = registry
        .prepare_sql(
            "novarocks_sql_mode",
            SessionPropertyValue::Varchar("sample_mode".into()),
        )
        .unwrap();
    assert_eq!(text.raw_value(), "sample_mode");
    let mut state = SessionSqlState::default();
    text.project_into(&mut state).unwrap();
    assert_eq!(state.sql_semantics.sql_mode().assignment(), "sample_mode");
    assert!(!state.sql_semantics.sql_mode().error_if_overflow());
    assert_eq!(text.raw_value(), "sample_mode");
}

#[test]
fn sql_names_ignore_case_while_headers_require_canonical_spelling() {
    let registry = registry();
    let lower = registry
        .lookup_system("task_concurrency", SessionPropertyOrigin::Header)
        .unwrap();
    let sql = registry
        .lookup_system("TASK_CONCURRENCY", SessionPropertyOrigin::Sql)
        .unwrap();
    assert!(Arc::ptr_eq(&lower, &sql));
    assert!(
        registry
            .lookup_system("TASK_CONCURRENCY", SessionPropertyOrigin::Header)
            .is_err()
    );
    assert!(matches!(
        registry.lookup_system("trc_unknown_property", SessionPropertyOrigin::Sql),
        Err(SessionPropertyError::UnknownProperty { .. })
    ));
    assert!(
        registry
            .prepare_sql("task_concurrency", SessionPropertyValue::Bigint(1))
            .is_err()
    );
}

#[test]
fn whole_header_checks_system_before_catalog_without_mutating_session() {
    let registry = registry();
    let port = NoCatalog {
        calls: AtomicUsize::new(0),
    };
    let raw = Vec::from([
        ("a_missing.x".into(), "1".into()),
        ("trc_unknown_property".into(), "1".into()),
    ]);
    assert!(
        matches!(registry.prepare_header_inputs(&raw, &port), Err(SessionPropertyError::UnknownProperty { name }) if name == "trc_unknown_property")
    );
    assert_eq!(port.calls.load(Ordering::SeqCst), 0);
    let raw = Vec::from([("a_missing.x".into(), "1".into())]);
    assert!(
        matches!(registry.prepare_header_inputs(&raw, &port), Err(SessionPropertyError::CatalogNotFound { catalog }) if catalog == "a_missing")
    );
}

#[test]
fn declaration_defaults_use_original_consumers_and_projection_keeps_other_settings() {
    let registry = registry();
    let original = novarocks_sql::compiler::SessionOptimizerSettings::declaration_defaults();
    let default = |name: &str| {
        registry
            .lookup_system(name, SessionPropertyOrigin::Header)
            .unwrap()
            .default_value()
            .cloned()
    };
    assert_eq!(
        default("novarocks_global_runtime_filter_build_max_size"),
        original
            .rf_build_max_bytes
            .map(|v| SessionPropertyValue::Bigint(i64::try_from(v).unwrap()))
    );
    assert_eq!(
        default("novarocks_global_runtime_filter_probe_min_selectivity"),
        original
            .rf_probe_min_selectivity
            .map(SessionPropertyValue::Double)
    );
    assert_eq!(
        default("max_recursion_depth"),
        Some(SessionPropertyValue::Integer(
            novarocks_sql::sql_mode::DEFAULT_RECURSIVE_CTE_MAX_DEPTH
        ))
    );
    let mut state = SessionSqlState::default();
    state
        .apply_session_property_text(&registry, "task_concurrency", "8")
        .unwrap();
    let before_mode = state.sql_semantics.clone();
    registry
        .prepare_sql(
            "query_max_memory_per_node",
            SessionPropertyValue::Varchar("1024B".into()),
        )
        .unwrap()
        .project_into(&mut state)
        .unwrap();
    assert_eq!(state.execution_settings.query_mem_limit_bytes(), Some(1024));
    assert_eq!(state.execution_settings.task_concurrency(), Some(8));
    assert_eq!(state.sql_semantics, before_mode);
    registry
        .prepare_sql("max_recursion_depth", SessionPropertyValue::Integer(8))
        .unwrap()
        .project_into(&mut state)
        .unwrap();
    assert_eq!(state.sql_semantics.recursive_cte_max_depth(), Some(8));
    assert!(
        registry
            .prepare_system_header("query_max_memory_per_node", "-1B")
            .is_err()
    );
    for value in [0, -1] {
        assert!(
            registry
                .prepare_sql("max_recursion_depth", SessionPropertyValue::Integer(value))
                .is_err()
        );
        assert!(
            registry
                .prepare_sql(
                    "novarocks_global_runtime_filter_build_max_size",
                    SessionPropertyValue::Bigint(-1)
                )
                .is_err()
        );
    }
}

fn identity(catalog: &str, generation: u64) -> CatalogPropertyIdentity {
    let catalog_name = CatalogName::parse(catalog).unwrap();
    CatalogPropertyIdentity {
        source_entry_id: uuid::Uuid::from_u128(u128::from(generation)),
        control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId::from_bytes(
            u128::from(generation).to_be_bytes(),
        ),
        binding_key: LocalConnectorBindingKey {
            catalog_name: catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes(
                u128::from(generation).to_be_bytes(),
            ),
        },
        catalog_name,
        connector_name: ConnectorName::parse("iceberg").unwrap(),
        generation,
    }
}
struct Factory {
    connector: ConnectorName,
}
impl CatalogPropertyDeclarationFactory for Factory {
    fn connector_name(&self) -> &ConnectorName {
        &self.connector
    }
    fn declarations(
        &self,
        _: &CatalogPropertyIdentity,
        configuration: &[(String, String)],
    ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
        let raw = configuration
            .iter()
            .find(|(key, _)| key == "default")
            .ok_or(SessionPropertyError::InvalidDeclaration {
                detail: "Test instance default missing",
            })?;
        let default: i32 = raw
            .1
            .parse()
            .map_err(|_| SessionPropertyError::InvalidDeclaration {
                detail: "Test instance default invalid",
            })?;
        ["limit", "threshold"]
            .into_iter()
            .map(|name| {
                PropertyDeclaration::catalog(
                    name,
                    SessionPropertyType::Integer,
                    Some(SessionPropertyValue::Integer(default)),
                    "Instance-configured limit",
                    false,
                    |value| {
                        if matches!(value, SessionPropertyValue::Integer(v) if *v > 0) {
                            Ok(())
                        } else {
                            Err("Value must be positive".into())
                        }
                    },
                )
            })
            .collect()
    }
}
fn catalog_registry() -> SessionPropertyRegistry {
    SessionPropertyRegistry::compose(
        declarations::system_declarations(&SessionPropertyBaseline::trino_defaults().unwrap())
            .unwrap(),
        vec![Arc::new(Factory {
            connector: ConnectorName::parse("iceberg").unwrap(),
        })],
    )
    .unwrap()
}

#[test]
fn same_connector_catalog_defaults_and_overrides_are_instance_bound() {
    let registry = catalog_registry();
    let first = registry
        .bind_catalog(
            "first",
            identity("first", 1),
            &[("default".into(), "4".into())],
        )
        .unwrap();
    let second = registry
        .bind_catalog(
            "second",
            identity("second", 2),
            &[("default".into(), "9".into())],
        )
        .unwrap();
    let mut inputs = SessionPropertyInputs::default();
    inputs.insert(first.prepare_header("first", "limit", "7").unwrap());
    inputs.insert(second.prepare_header("second", "limit", "8").unwrap());
    assert_eq!(
        inputs.read_catalog_override(&first, "limit"),
        Some(&SessionPropertyValue::Integer(7))
    );
    assert_eq!(
        inputs.read_catalog_override(&second, "limit"),
        Some(&SessionPropertyValue::Integer(8))
    );
    assert_eq!(
        first.lookup("limit").unwrap().default_value(),
        Some(&SessionPropertyValue::Integer(4))
    );
    assert_eq!(
        second.lookup("limit").unwrap().default_value(),
        Some(&SessionPropertyValue::Integer(9))
    );
    let recreated = registry
        .bind_catalog(
            "first",
            identity("first", 3),
            &[("default".into(), "11".into())],
        )
        .unwrap();
    assert_eq!(inputs.read_catalog_override(&recreated, "limit"), None);
    assert_eq!(
        inputs.connector_catalog_overrides("first", first.identity().unwrap().control_runtime_id)["limit"],
        novarocks_connector_api::connector::read_stack::SessionPropertyValue::Integer(7),
    );
    assert!(
        inputs
            .connector_catalog_overrides("first", recreated.identity().unwrap().control_runtime_id)
            .is_empty()
    );
    assert_eq!(inputs.raw_catalog_value("first", "limit"), Some("7"));
    let metadata = registry
        .visible_metadata(&inputs, &[Arc::new(recreated)])
        .unwrap();
    let first = metadata
        .iter()
        .find(|row| row.name == "first.limit")
        .unwrap();
    assert_eq!(first.value.as_deref(), Some("11"));
    assert_eq!(first.default.as_deref(), Some("11"));
}

#[test]
fn catalog_override_requires_the_admitted_opaque_binding_key() {
    let registry = catalog_registry();
    let first = identity("first", 1);
    let mut replacement = first.clone();
    replacement.binding_key.incarnation = LocalConnectorBindingEpoch::from_bytes([41; 16]);
    let config = [("default".into(), "4".into())];
    let metadata = registry
        .bind_catalog("first", first.clone(), &config)
        .unwrap();
    let mut inputs = SessionPropertyInputs::default();
    inputs.insert(metadata.prepare_header("first", "limit", "7").unwrap());
    assert_eq!(
        inputs.read_catalog_override_for_binding(&first.binding_key, "limit"),
        Some(&SessionPropertyValue::Integer(7))
    );
    assert_eq!(
        inputs.read_catalog_override_for_binding(&replacement.binding_key, "limit"),
        None
    );

    let metadata = registry
        .bind_catalog("first", replacement.clone(), &config)
        .unwrap();
    assert_eq!(inputs.read_catalog_override(&metadata, "limit"), None);
    replacement.binding_key.catalog_name = CatalogName::parse("other").unwrap();
    assert!(matches!(
        registry.bind_catalog("first", replacement, &config),
        Err(SessionPropertyError::CatalogIdentityMismatch)
    ));
}

#[test]
fn catalog_failures_keep_absent_unavailable_and_ready_distinct() {
    struct Unavailable;
    impl SessionCatalogPropertyPort for Unavailable {
        fn session_property_catalog(
            &self,
            _: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            Ok(SessionCatalogPropertyAdmission::Unavailable(
                QueryServiceError::new(
                    QueryServiceErrorKind::Unavailable,
                    "Original catalog unavailable",
                ),
            ))
        }
    }
    let registry = registry();
    let raw = Vec::from([("lake.limit".into(), "1".into())]);
    let error = registry
        .prepare_header_inputs(&raw, &Unavailable)
        .unwrap_err();
    assert!(
        matches!(error, SessionPropertyError::Source(ref source) if source.kind() == QueryServiceErrorKind::Unavailable && source.message() == "Original catalog unavailable")
    );
    let local = CatalogPropertyMetadata::local("memory");
    assert!(
        matches!(local.prepare_header("memory", "limit", "1"), Err(SessionPropertyError::UnknownProperty { name }) if name == "memory.limit")
    );
    assert!(matches!(
        local.prepare_header("another", "limit", "1"),
        Err(SessionPropertyError::CatalogIdentityMismatch)
    ));
}

#[test]
fn duplicate_declarations_are_scoped_and_hidden_metadata_stays_hidden() {
    let property = || {
        PropertyDeclaration::catalog(
            "private",
            SessionPropertyType::Boolean,
            Some(SessionPropertyValue::Boolean(false)),
            "Hidden property",
            true,
            |_| Ok(()),
        )
        .unwrap()
    };
    assert!(
        matches!(SessionPropertyRegistry::compose(vec![property(), property()], Vec::new()), Err(SessionPropertyError::DuplicateProperty { name }) if name == "private")
    );
    let registry = SessionPropertyRegistry::compose(vec![property()], Vec::new()).unwrap();
    assert!(
        registry
            .visible_metadata(&SessionPropertyInputs::default(), &[])
            .unwrap()
            .is_empty()
    );
    assert!(
        PropertyDeclaration::catalog(
            "UPPER",
            SessionPropertyType::Boolean,
            None,
            "Invalid name",
            false,
            |_| Ok(())
        )
        .is_err()
    );
    assert!(
        PropertyDeclaration::catalog(
            "wrong_type",
            SessionPropertyType::Integer,
            Some(SessionPropertyValue::Bigint(1)),
            "Invalid default",
            false,
            |_| Ok(())
        )
        .is_err()
    );
    let factory = || {
        Arc::new(Factory {
            connector: ConnectorName::parse("iceberg").unwrap(),
        }) as Arc<dyn CatalogPropertyDeclarationFactory>
    };
    assert!(matches!(
        SessionPropertyRegistry::compose(Vec::new(), vec![factory(), factory()]),
        Err(SessionPropertyError::DuplicateConnector { .. })
    ));
}

struct ConstantControl(Option<novarocks_scalar_types::CompileControlError>);
impl novarocks_scalar_types::PureCompileControl for ConstantControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        self.0.clone().map_or(Ok(()), Err)
    }
}
fn constant_pool(
    array: arrow::array::ArrayRef,
    ty: novarocks_scalar_types::FunctionValueType,
) -> novarocks_constant_types::ConstantPool {
    let field = Arc::new(
        ty.try_to_field("original_source_field")
            .unwrap()
            .with_metadata(std::collections::HashMap::from([(
                "source.annotation".to_owned(),
                "retained".to_owned(),
            )])),
    );
    // The test owns three tiny rows. These are test construction bounds, not
    // production session limits or an alternative constant factory.
    let policy = novarocks_constant_types::ConstantValidation::bounded(
        novarocks_constant_types::ConstantPolicy {
            max_rows: 3,
            max_array_nodes: 4,
            // Each of the three list slots can reach both stored child values.
            max_logical_elements: 9,
            max_retained_buffer_bytes: 65536,
            max_type_depth: 4,
            max_type_nodes: 4,
            max_dictionary_depth: 2,
            max_metadata_bytes: 65536,
            max_library_validation_work: 65536,
            max_library_validation_bytes: 65536,
        },
    );
    novarocks_constant_types::ConstantPool::try_new(
        field,
        ty,
        array.to_data(),
        policy,
        novarocks_scalar_types::CompilePhase::Validate,
        &ConstantControl(None),
    )
    .unwrap()
}

#[test]
fn checked_sql_constants_read_selected_ordinal_and_retain_complete_source() {
    use arrow::{
        array::{ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray},
        datatypes::DataType,
    };
    use novarocks_scalar_types::FunctionValueType;
    let registry = registry();
    let cases: Vec<(&str, ArrayRef, SessionPropertyValue)> = vec![
        (
            "enable_dynamic_filtering",
            Arc::new(BooleanArray::from(vec![false, true, false])),
            SessionPropertyValue::Boolean(true),
        ),
        (
            "task_concurrency",
            Arc::new(Int32Array::from(vec![99, 4, 88])),
            SessionPropertyValue::Integer(4),
        ),
        (
            "novarocks_global_runtime_filter_build_max_size",
            Arc::new(Int64Array::from(vec![99, 9_007_199_254_740_993, 88])),
            SessionPropertyValue::Bigint(9_007_199_254_740_993),
        ),
        (
            "novarocks_global_runtime_filter_probe_min_selectivity",
            Arc::new(Float64Array::from(vec![99.0, 2.5, 88.0])),
            SessionPropertyValue::Double(2.5),
        ),
        (
            "novarocks_sql_mode",
            Arc::new(StringArray::from(vec![
                "unused",
                "SAMPLE_MODE",
                "different",
            ])),
            SessionPropertyValue::Varchar("SAMPLE_MODE".into()),
        ),
    ];
    for (name, array, expected) in cases {
        let ty = FunctionValueType::new(array.data_type().clone(), false);
        let pool = constant_pool(array, ty.clone());
        let source = pool.value(1).unwrap();
        let admitted = registry
            .prepare_sql_constant(name, &source, &ConstantControl(None))
            .unwrap();
        assert_eq!(admitted.value(), &expected);
        let retained = admitted.constant_source().unwrap();
        assert_eq!(retained.ordinal(), 1);
        assert_eq!(retained.value_type(), &ty);
        assert_eq!(retained.field().name(), "original_source_field");
        assert_eq!(
            retained
                .field()
                .metadata()
                .get("source.annotation")
                .map(String::as_str),
            Some("retained")
        );
        assert!(Arc::ptr_eq(retained.pool().array(), source.pool().array()));
        let mut state = SessionSqlState::default();
        let effects = crate::session_effects::SessionEffects::property(admitted.clone());
        state.apply_effects(&effects).unwrap();
        assert_eq!(state.property_inputs().read_override(name), Some(&expected));
        assert!(
            state
                .property_inputs()
                .system_overrides()
                .all(|value| value.constant_source().is_none())
        );
        assert!(
            admitted.constant_source().is_some(),
            "the prepared consumer still owns its original source"
        );
    }
    // SQL must perform widening before this checked target read. A smaller
    // carrier is not retagged merely because its selected value fits.
    let pool = constant_pool(
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        FunctionValueType::new(DataType::Int32, false),
    );
    assert!(matches!(
        registry.prepare_sql_constant(
            "novarocks_global_runtime_filter_build_max_size",
            &pool.value(1).unwrap(),
            &ConstantControl(None)
        ),
        Err(SessionPropertyError::InvalidValue { .. })
    ));
}

#[test]
fn checked_sql_constants_reject_actual_null_and_nominal_lookalikes() {
    use arrow::{
        array::{Int32Array, LargeBinaryArray},
        datatypes::DataType,
    };
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    let registry = registry();
    let pool = constant_pool(
        Arc::new(Int32Array::from(vec![Some(4), None, Some(8)])),
        FunctionValueType::new(DataType::Int32, true),
    );
    assert!(
        matches!(registry.prepare_sql_constant("task_concurrency", &pool.value(1).unwrap(), &ConstantControl(None)), Err(SessionPropertyError::NullValue { name }) if name == "task_concurrency")
    );
    // A nullable declaration does not make a selected non-NULL value NULL.
    assert_eq!(
        registry
            .prepare_sql_constant(
                "task_concurrency",
                &pool.value(2).unwrap(),
                &ConstantControl(None)
            )
            .unwrap()
            .value(),
        &SessionPropertyValue::Integer(8)
    );
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let nominal = constant_pool(
        Arc::new(LargeBinaryArray::from(vec![b"\x02\x20".as_slice(); 3])),
        ty,
    );
    assert!(matches!(
        registry.prepare_sql_constant(
            "novarocks_sql_mode",
            &nominal.value(1).unwrap(),
            &ConstantControl(None)
        ),
        Err(SessionPropertyError::InvalidValue { .. })
    ));
}

#[test]
fn catalog_sql_constant_keeps_the_bound_generation_and_qualified_errors() {
    use arrow::{array::Int32Array, datatypes::DataType};
    use novarocks_scalar_types::FunctionValueType;

    let registry = catalog_registry();
    let catalog = registry
        .bind_catalog(
            "first",
            identity("first", 1),
            &[("default".into(), "4".into())],
        )
        .unwrap();
    let pool = constant_pool(
        Arc::new(Int32Array::from(vec![7, -1])),
        FunctionValueType::new(DataType::Int32, false),
    );
    let property = catalog
        .lookup_sql("LIMIT")
        .unwrap()
        .validate_value(&pool.value(0).unwrap(), &ConstantControl(None))
        .unwrap();
    assert_eq!(property.qualified_name(), "first.limit");
    assert_eq!(
        property.scope(),
        &SessionPropertyScope::Catalog {
            catalog: "first".into(),
            identity: catalog.identity().cloned(),
        }
    );
    assert_eq!(property.value(), &SessionPropertyValue::Integer(7));
    assert!(property.constant_source().is_some());
    let invalid = catalog
        .lookup_sql("limit")
        .unwrap()
        .validate_value(&pool.value(1).unwrap(), &ConstantControl(None))
        .unwrap_err();
    assert!(matches!(
        invalid,
        SessionPropertyError::InvalidValue { name, .. } if name == "first.limit"
    ));
}

#[test]
fn checked_sql_constant_control_refusals_remain_typed() {
    use arrow::{array::Int32Array, datatypes::DataType};
    use novarocks_scalar_types::{CompileControlError, FunctionValueType};
    let registry = registry();
    let pool = constant_pool(
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        FunctionValueType::new(DataType::Int32, false),
    );
    for original in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let error = registry
            .prepare_sql_constant(
                "task_concurrency",
                &pool.value(1).unwrap(),
                &ConstantControl(Some(original.clone())),
            )
            .unwrap_err();
        assert!(
            matches!(error, SessionPropertyError::Constant(novarocks_constant_types::ConstantError::Control(actual)) if actual == original)
        );
    }
}

#[test]
fn an_admitted_catalog_property_requires_a_lossless_name_only_for_connection_effects() {
    struct Catalog(Arc<CatalogPropertyMetadata>);
    impl SessionCatalogPropertyPort for Catalog {
        fn session_property_catalog(
            &self,
            catalog: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            assert_eq!(catalog, self.0.catalog());
            Ok(SessionCatalogPropertyAdmission::Ready(self.0.clone()))
        }
    }
    let registry = catalog_registry();
    for (catalog, replays) in [
        ("a.b", true),
        ("iceberg tables", true),
        ("café", false),
        ("a,b", false),
        ("a=b", false),
        (" leading", false),
    ] {
        let metadata = registry
            .bind_catalog(
                catalog,
                identity(catalog, 1),
                &[("default".into(), "4".into())],
            )
            .unwrap();
        let port = Catalog(Arc::new(metadata));
        let source = format!(r#"WITH SESSION "{catalog}"."limit" = 7 SELECT 1"#);
        let query = novarocks_sql_parser::parser::parse_query(&source).unwrap();
        let property = registry
            .resolve_sql_property(&query.session_properties[0].name, &port)
            .unwrap();
        assert_eq!(property.qualified_name(), format!("{catalog}.limit"));
        assert_eq!(
            property.require_connection_replay().is_ok(),
            replays,
            "{catalog:?}"
        );
    }
}

#[test]
fn one_statement_reuses_one_original_catalog_instance_snapshot() {
    struct Port {
        calls: AtomicUsize,
        metadata: Arc<CatalogPropertyMetadata>,
    }
    impl SessionCatalogPropertyPort for Port {
        fn session_property_catalog(
            &self,
            _: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(SessionCatalogPropertyAdmission::Ready(
                self.metadata.clone(),
            ))
        }
    }
    let registry = catalog_registry();
    let metadata = Arc::new(
        registry
            .bind_catalog(
                "first",
                identity("first", 1),
                &[("default".into(), "4".into())],
            )
            .unwrap(),
    );
    let port = Port {
        calls: AtomicUsize::new(0),
        metadata: metadata.clone(),
    };
    let raw = Vec::from([
        ("first.limit".into(), "7".into()),
        ("first.threshold".into(), "8".into()),
    ]);
    let inputs = registry.prepare_header_inputs(&raw, &port).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        inputs.read_catalog_override(&metadata, "limit"),
        Some(&SessionPropertyValue::Integer(7))
    );
    assert_eq!(
        inputs.read_catalog_override(&metadata, "threshold"),
        Some(&SessionPropertyValue::Integer(8))
    );
}

#[test]
fn catalog_composition_rejects_instance_duplicates_and_requires_connector_factory() {
    struct DuplicateFactory {
        connector: ConnectorName,
    }
    impl CatalogPropertyDeclarationFactory for DuplicateFactory {
        fn connector_name(&self) -> &ConnectorName {
            &self.connector
        }
        fn declarations(
            &self,
            _: &CatalogPropertyIdentity,
            _: &[(String, String)],
        ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
            let declaration = || {
                PropertyDeclaration::catalog(
                    "limit",
                    SessionPropertyType::Integer,
                    None,
                    "Duplicate instance declaration",
                    false,
                    |_| Ok(()),
                )
                .unwrap()
            };
            Ok(vec![declaration(), declaration()])
        }
    }
    let connector = ConnectorName::parse("iceberg").unwrap();
    let duplicate =
        SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(DuplicateFactory {
            connector: connector.clone(),
        })])
        .unwrap();
    assert!(
        matches!(duplicate.bind_catalog("lake", identity("lake", 1), &[]), Err(SessionPropertyError::DuplicateProperty { name }) if name == "limit")
    );
    assert!(matches!(
        registry().bind_catalog("lake", identity("lake", 1), &[]),
        Err(SessionPropertyError::InvalidDeclaration { .. })
    ));
    let empty = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
        EmptyCatalogPropertyDeclarationFactory::new(connector),
    )])
    .unwrap();
    let metadata = empty
        .bind_catalog("lake", identity("lake", 1), &[])
        .unwrap();
    assert!(
        metadata
            .lookup("query_partition_filter_required_schemas")
            .is_ok()
    );
    assert!(
        matches!(metadata.prepare_header("lake", "limit", "1"), Err(SessionPropertyError::UnknownProperty { name }) if name == "lake.limit")
    );
}

fn application_declaration(name: &str) -> PropertyDeclaration {
    PropertyDeclaration::catalog(
        name,
        SessionPropertyType::Boolean,
        Some(SessionPropertyValue::Boolean(true)),
        "Application declaration",
        false,
        |_| Ok(()),
    )
    .unwrap()
}

#[test]
fn catalog_application_declarations_keep_instance_identity_and_connector_defaults() {
    let iceberg = ConnectorName::parse("iceberg").unwrap();
    let paimon = ConnectorName::parse("paimon").unwrap();
    let registry = SessionPropertyRegistry::with_catalog_factories(vec![
        Arc::new(Factory {
            connector: iceberg.clone(),
        }),
        Arc::new(EmptyCatalogPropertyDeclarationFactory::new(paimon.clone())),
    ])
    .unwrap()
    .with_catalog_application_declarations([
        (iceberg.clone(), application_declaration("app_enabled")),
        (iceberg, application_declaration("another_app_property")),
    ])
    .unwrap();

    let first = registry
        .bind_catalog(
            "first",
            identity("first", 1),
            &[("default".into(), "4".into())],
        )
        .unwrap();
    let second = registry
        .bind_catalog(
            "second",
            identity("second", 2),
            &[("default".into(), "9".into())],
        )
        .unwrap();
    let mut inputs = SessionPropertyInputs::default();
    inputs.insert(
        first
            .prepare_header("first", "app_enabled", "false")
            .unwrap(),
    );
    assert_eq!(
        inputs.read_catalog_override(&first, "app_enabled"),
        Some(&SessionPropertyValue::Boolean(false))
    );
    assert_eq!(inputs.read_catalog_override(&second, "app_enabled"), None);
    for (metadata, expected) in [(&first, 4), (&second, 9)] {
        assert_eq!(
            metadata.lookup("limit").unwrap().default_value(),
            Some(&SessionPropertyValue::Integer(expected))
        );
        for name in ["app_enabled", "another_app_property"] {
            assert_eq!(
                metadata.lookup(name).unwrap().default_value(),
                Some(&SessionPropertyValue::Boolean(true))
            );
        }
    }
    let recreated = registry
        .bind_catalog(
            "first",
            identity("first", 3),
            &[("default".into(), "5".into())],
        )
        .unwrap();
    assert_eq!(
        inputs.read_catalog_override(&recreated, "app_enabled"),
        None
    );

    let metadata = registry
        .bind_catalog(
            "other",
            CatalogPropertyIdentity {
                connector_name: paimon,
                ..identity("other", 4)
            },
            &[],
        )
        .unwrap();
    assert_eq!(metadata.declarations().count(), 0);
    assert!(matches!(
        metadata.lookup("app_enabled"),
        Err(SessionPropertyError::UnknownProperty { name }) if name == "other.app_enabled"
    ));
    assert!(matches!(
        registry.prepare_header_inputs(
            &[("absent.app_enabled".into(), "true".into())],
            &NoCatalog { calls: AtomicUsize::new(0) },
        ),
        Err(SessionPropertyError::CatalogNotFound { catalog }) if catalog == "absent"
    ));
}

#[test]
fn catalog_composition_rejects_cross_source_names_and_requires_its_primary_connector() {
    let connector = ConnectorName::parse("iceberg").unwrap();
    let app = |name| (connector.clone(), application_declaration(name));
    assert!(matches!(
        registry().with_catalog_application_declarations([app("app_enabled")]),
        Err(SessionPropertyError::InvalidDeclaration { .. })
    ));
    assert!(matches!(
        catalog_registry().with_catalog_application_declarations([app("app_enabled"), app("app_enabled")]),
        Err(SessionPropertyError::DuplicateProperty { name }) if name == "app_enabled"
    ));

    let registry = catalog_registry()
        .with_catalog_application_declarations([app("limit")])
        .unwrap();
    assert!(matches!(
        registry.bind_catalog("lake", identity("lake", 1), &[]),
        Err(SessionPropertyError::InvalidDeclaration {
            detail: "Test instance default missing"
        })
    ));
    assert!(matches!(
        registry.bind_catalog("lake", identity("lake", 1), &[("default".into(), "4".into())]),
        Err(SessionPropertyError::DuplicateProperty { name }) if name == "limit"
    ));
}

#[test]
fn sql_query_properties_use_the_original_session_and_admitted_catalog_binding() {
    use crate::session_effects::SessionEffects;
    use arrow::{array::Int32Array, datatypes::DataType};
    use novarocks_scalar_types::FunctionValueType;

    struct Catalog(Arc<CatalogPropertyMetadata>, AtomicUsize);
    impl SessionCatalogPropertyPort for Catalog {
        fn session_property_catalog(
            &self,
            name: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            assert_eq!(name, "first");
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(SessionCatalogPropertyAdmission::Ready(Arc::clone(&self.0)))
        }
    }

    let registry = catalog_registry();
    let metadata = Arc::new(
        registry
            .bind_catalog(
                "first",
                identity("first", 1),
                &[("default".into(), "4".into())],
            )
            .unwrap(),
    );
    let catalogs = Catalog(Arc::clone(&metadata), AtomicUsize::new(0));
    let source = r#"WITH SESSION "FIRST"."LIMIT" = 7, TASK_CONCURRENCY = 4 SELECT 1"#;
    let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
    let mut original = SessionSqlState::default();
    original
        .apply_effects(&SessionEffects::property(
            registry
                .prepare_sql("task_concurrency", SessionPropertyValue::Integer(2))
                .unwrap(),
        ))
        .unwrap();
    let pool = constant_pool(
        Arc::new(Int32Array::from(vec![-1, 7, 4])),
        FunctionValueType::new(DataType::Int32, false),
    );
    let mut calls = 0;
    let effective = registry
        .prepare_query_session(
            source,
            &query.session_properties,
            &original,
            &catalogs,
            &ConstantControl(None),
            |base, property, value| {
                assert!(std::ptr::eq(base, &original));
                assert_eq!(base.execution_settings().task_concurrency(), Some(2));
                assert_eq!(
                    base.property_inputs()
                        .read_catalog_override(&metadata, "limit"),
                    None
                );
                assert!(std::ptr::eq(value, &query.session_properties[calls].value));
                assert_eq!(
                    property.qualified_name(),
                    ["first.limit", "task_concurrency"][calls]
                );
                assert_eq!(property.value_type(), SessionPropertyType::Integer);
                calls += 1;
                Ok(pool.value(u32::try_from(calls).unwrap()).unwrap())
            },
        )
        .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(catalogs.1.load(Ordering::SeqCst), 1);
    assert_eq!(effective.execution_settings().task_concurrency(), Some(4));
    assert_eq!(
        effective
            .property_inputs()
            .read_catalog_override(&metadata, "limit"),
        Some(&SessionPropertyValue::Integer(7))
    );
    let replacement = registry
        .bind_catalog(
            "first",
            identity("first", 2),
            &[("default".into(), "4".into())],
        )
        .unwrap();
    assert_eq!(
        effective
            .property_inputs()
            .read_catalog_override(&replacement, "limit"),
        None
    );
    assert_eq!(original.execution_settings().task_concurrency(), Some(2));
    assert_eq!(
        original
            .property_inputs()
            .read_catalog_override(&metadata, "limit"),
        None
    );

    let resolved = registry
        .resolve_sql_property(&query.session_properties[0].name, &catalogs)
        .unwrap();
    let value = pool.value(1).unwrap();
    let assigned = resolved
        .validate_sql_value(&value, &ConstantControl(None))
        .unwrap();
    let retained = assigned.constant_source().unwrap();
    assert_eq!(retained.ordinal(), 1);
    assert_eq!(retained.value_type(), value.value_type());
    assert!(std::ptr::eq(retained.field(), value.field()));
    assert!(Arc::ptr_eq(retained.pool().array(), value.pool().array()));

    let mut connection = original;
    connection
        .apply_effects(&SessionEffects::property(assigned))
        .unwrap();
    let reset = SessionEffects::reset_property(resolved);
    assert_eq!(
        reset.reset_properties().collect::<Vec<_>>(),
        ["first.limit"]
    );
    connection.apply_effects(&reset).unwrap();
    assert_eq!(
        connection
            .property_inputs()
            .read_catalog_override(&metadata, "limit"),
        None
    );
    assert_eq!(
        connection
            .property_inputs()
            .raw_catalog_value("first", "limit"),
        None
    );
    assert_eq!(
        metadata.lookup("limit").unwrap().default_value(),
        Some(&SessionPropertyValue::Integer(4))
    );
    assert_eq!(connection.execution_settings().task_concurrency(), Some(2));

    let reset = SessionEffects::reset_property(
        registry
            .resolve_sql_property(&query.session_properties[1].name, &catalogs)
            .unwrap(),
    );
    connection.apply_effects(&reset).unwrap();
    assert_eq!(connection.execution_settings().task_concurrency(), None);
    assert_eq!(connection.render_session_property("task_concurrency"), None);
    assert_eq!(
        reset.reset_properties().collect::<Vec<_>>(),
        ["task_concurrency"]
    );
}

#[test]
fn catalog_query_priority_does_not_replace_a_system_priority() {
    use arrow::{array::BooleanArray, datatypes::DataType};
    use novarocks_scalar_types::FunctionValueType;

    struct Catalog(Arc<CatalogPropertyMetadata>);
    impl SessionCatalogPropertyPort for Catalog {
        fn session_property_catalog(
            &self,
            name: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            assert_eq!(name, "lake");
            Ok(SessionCatalogPropertyAdmission::Ready(self.0.clone()))
        }
    }

    let registry = catalog_registry()
        .with_catalog_application_declarations([(
            ConnectorName::parse("iceberg").unwrap(),
            application_declaration("query_priority"),
        )])
        .unwrap();
    let catalog = Catalog(Arc::new(
        registry
            .bind_catalog(
                "lake",
                identity("lake", 1),
                &[("default".into(), "4".into())],
            )
            .unwrap(),
    ));
    let mut original = registry.new_session_sql_state();
    original
        .apply_session_property_text(&registry, "query_priority", "3")
        .unwrap();
    let source = r#"WITH SESSION lake."QUERY_PRIORITY" = false SELECT 1"#;
    let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
    let pool = constant_pool(
        Arc::new(BooleanArray::from(vec![false])),
        FunctionValueType::new(DataType::Boolean, false),
    );
    let local = registry
        .prepare_query_session(
            source,
            &query.session_properties,
            &original,
            &catalog,
            &ConstantControl(None),
            |_, _, _| Ok(pool.value(0).unwrap()),
        )
        .unwrap();
    let inputs = local.property_inputs();
    assert_eq!(
        inputs.read_catalog_override(&catalog.0, "query_priority"),
        Some(&SessionPropertyValue::Boolean(false))
    );
    assert_eq!(
        inputs.query_priority().unwrap(),
        QueryPriority {
            value: 3,
            origin: PriorityOrigin::Session
        }
    );
}

#[test]
fn sql_query_property_errors_keep_order_and_real_name_parts() {
    use arrow::{array::Int32Array, datatypes::DataType};
    use novarocks_scalar_types::FunctionValueType;

    let registry = registry();
    let catalogs = NoCatalog {
        calls: AtomicUsize::new(0),
    };
    let original = SessionSqlState::default();
    let pool = constant_pool(
        Arc::new(Int32Array::from(vec![99, 2, 88])),
        FunctionValueType::new(DataType::Int32, false),
    );
    let source = r#"WITH SESSION task_concurrency = 2, "TASK_CONCURRENCY" = 1 / 0 SELECT 1"#;
    let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
    let mut calls = 0;
    let result = registry.prepare_query_session(
        source,
        &query.session_properties,
        &original,
        &catalogs,
        &ConstantControl(None),
        |_, _, value| {
            assert!(std::ptr::eq(value, &query.session_properties[0].value));
            calls += 1;
            Ok(pool.value(1).unwrap())
        },
    );
    let error = result.err().expect("the canonical name is duplicated");
    let error = error.user_error().unwrap();
    assert_eq!(error.code().as_str(), "sql.admit.invalid_session_property");
    assert_eq!(
        error.location(),
        Some(
            &query.session_properties[1]
                .span
                .to_user_error_location(source)
        )
    );
    assert_eq!(calls, 1);
    assert_eq!(original.execution_settings().task_concurrency(), None);

    for (source, code, bindings) in [
        (
            r#"WITH SESSION "FIRST.LIMIT" = 2 SELECT 1"#,
            "sql.admit.invalid_session_property",
            0,
        ),
        (
            r#"WITH SESSION "FIRST"."LIMIT" = 2 SELECT 1"#,
            "sql.admit.session_catalog_not_found",
            1,
        ),
    ] {
        let query = novarocks_sql_parser::parser::parse_query(source).unwrap();
        let result = registry.prepare_query_session(
            source,
            &query.session_properties,
            &original,
            &catalogs,
            &ConstantControl(None),
            |_, _, _| panic!("bind before evaluating the original expression"),
        );
        let error = result.err().expect("the property cannot be bound");
        assert_eq!(error.user_error().unwrap().code().as_str(), code);
        assert_eq!(catalogs.calls.load(Ordering::SeqCst), bindings);
    }
}

#[test]
fn explain_detail_keeps_the_session_default_and_rejects_other_values() {
    use crate::session_effects::SessionEffects;
    use crate::sql::session::ExplainDetail;

    let registry = registry();
    let mut state = SessionSqlState::default();
    assert_eq!(
        state.execution_settings().explain_detail(),
        ExplainDetail::Normal
    );
    assert_eq!(
        state.render_session_property("novarocks_explain_detail"),
        None
    );
    let property = registry
        .prepare_system_header("novarocks_explain_detail", "LOGICAL_VERBOSE")
        .unwrap();
    state
        .apply_effects(&SessionEffects::property(property))
        .unwrap();
    assert_eq!(
        state.execution_settings().explain_detail(),
        ExplainDetail::LogicalVerbose
    );
    assert!(matches!(
        registry.prepare_sql(
            "novarocks_explain_detail",
            SessionPropertyValue::Varchar("ANALYZE".into())
        ),
        Err(SessionPropertyError::InvalidValue { detail, .. })
            if detail.contains(
                "Expected NORMAL, VERBOSE, CONTRACT, LOGICAL, or LOGICAL_VERBOSE"
            )
    ));
}

#[tokio::test]
async fn checked_inputs_use_declared_system_names_and_actual_catalog_instances() {
    use novarocks_access_control::{
        AccessError, AccessSubject, CatalogAction, StatementAccess, SystemAction,
    };
    use novarocks_access_control_testkit::{Call, TestPolicy};
    let registry = catalog_registry();
    let mut inputs = registry
        .prepare_header_inputs(
            &[("enable_dynamic_filtering".into(), "TRUE".into())],
            &NoCatalog {
                calls: AtomicUsize::new(0),
            },
        )
        .unwrap();
    for name in ["first", "second"] {
        let instance = registry
            .bind_catalog(name, identity(name, 1), &[("default".into(), "4".into())])
            .unwrap();
        inputs.insert(instance.prepare_header(name, "limit", "7").unwrap());
    }
    let policy = std::sync::Arc::new(TestPolicy::default());
    let access = StatementAccess {
        subject: AccessSubject::new("alice", vec![]).unwrap(),
        policy: policy.clone(),
    };
    policy.decide(|_, call| match call {
        Call::Catalog(name, _) if name == "second" => Err(AccessError::Denied(name.clone())),
        _ => Ok(()),
    });
    assert_eq!(
        inputs.check_access(&access).await,
        Err(AccessError::Denied("second".into()))
    );
    assert_eq!(
        policy
            .calls()
            .into_iter()
            .map(|(_, call)| call)
            .collect::<Vec<_>>(),
        [
            Call::System(SystemAction::SetSystemSessionProperty(
                "enable_dynamic_filtering".into()
            )),
            Call::Catalog(
                "first".into(),
                CatalogAction::SetCatalogSessionProperty("limit".into())
            ),
            Call::Catalog(
                "second".into(),
                CatalogAction::SetCatalogSessionProperty("limit".into())
            ),
        ]
    );
}

#[test]
fn hide_inaccessible_columns_preserves_deployment_restrictions() {
    for hide in [false, true] {
        let baseline = SessionPropertyBaseline::trino_defaults()
            .unwrap()
            .with_hide_inaccessible_columns(hide, SessionPropertyDefaultVisibility::Public);
        let registry =
            SessionPropertyRegistry::with_configured_baseline(Vec::new(), baseline).unwrap();
        let key = "hide_inaccessible_columns";
        let mut state = registry.new_session_sql_state();
        state
            .apply_session_property_text(&registry, key, "true")
            .unwrap();
        assert!(state.sql_semantics().hide_inaccessible_columns());
        assert_eq!(
            state
                .apply_session_property_text(&registry, key, "false")
                .is_err(),
            hide
        );
        state
            .apply_session_property_text(&registry, key, "true")
            .unwrap();
        let parsed = novarocks_sql_parser::parser::parse_query(
            "WITH SESSION hide_inaccessible_columns=true SELECT 1",
        )
        .unwrap();
        let property = registry
            .resolve_sql_property(
                &parsed.session_properties[0].name,
                &NoCatalog {
                    calls: AtomicUsize::new(0),
                },
            )
            .unwrap();
        state
            .apply_effects(&crate::session_effects::SessionEffects::reset_property(
                property,
            ))
            .unwrap();
        assert_eq!(state.sql_semantics().hide_inaccessible_columns(), hide);
        assert_eq!(
            registry
                .new_session_sql_state()
                .sql_semantics()
                .hide_inaccessible_columns(),
            hide
        );
        assert!(registry.prepare_system_header(key, "true").is_ok());
        assert_eq!(registry.prepare_system_header(key, "false").is_err(), hide);
        assert!(registry.prepare_system_header(key, "1").is_err());
    }
}
