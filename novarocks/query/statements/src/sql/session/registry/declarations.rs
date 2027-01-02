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

//! Each public system name occurs once, beside its type, default and projection.
use super::super::SessionExecutionSettings;
use super::*;
use novarocks_sql::{
    compiler::{JoinDistributionType, JoinReorderingStrategy, SessionOptimizerSettings},
    sql_mode::{SqlMode, SqlSemanticSettings},
};
use std::num::NonZeroU32;

#[derive(Clone, Copy)]
enum Constraint {
    Any,
    NonNegative,
    Positive,
    PowerOfTwo,
    ExplainDetail,
    JoinDistribution,
    JoinReordering,
    ReorderedJoins,
    OptimizerRules,
}

/// Names listed by a comma-separated rule value. Blank entries carry no name.
fn listed_rules(value: &str) -> impl Iterator<Item = &str> {
    value
        .split(',')
        .map(str::trim)
        .filter(|rule| !rule.is_empty())
}

fn check(constraint: Constraint, value: &SessionPropertyValue) -> Result<(), String> {
    use SessionPropertyValue as V;
    if let (Constraint::OptimizerRules, V::Varchar(rules)) = (constraint, value) {
        return match listed_rules(rules)
            .find(|rule| !novarocks_sql::compiler::is_known_rule_name(rule))
        {
            Some(unknown) => Err(format!("Unknown optimizer rule '{unknown}'")),
            None => Ok(()),
        };
    }
    let accepted = match constraint {
        Constraint::Any => true,
        Constraint::NonNegative => match value {
            V::Integer(v) => *v >= 0,
            V::Bigint(v) => *v >= 0,
            _ => false,
        },
        Constraint::Positive => match value {
            V::Integer(v) => *v > 0,
            V::Bigint(v) => *v > 0,
            _ => false,
        },
        Constraint::PowerOfTwo => {
            matches!(value, V::Integer(v) if super::trino_484::positive_power_of_two(*v))
        }
        Constraint::JoinDistribution => {
            matches!(value, V::Varchar(v) if v.parse::<JoinDistributionType>().is_ok())
        }
        Constraint::JoinReordering => {
            matches!(value, V::Varchar(v) if v.parse::<JoinReorderingStrategy>().is_ok())
        }
        Constraint::ReorderedJoins => {
            matches!(value, V::Integer(v) if usize::try_from(*v).is_ok_and(|v| {
                SessionOptimizerSettings::MAX_REORDERED_JOINS_RANGE.contains(&v)
            }))
        }
        Constraint::OptimizerRules => false,
        Constraint::ExplainDetail => {
            matches!(value, V::Varchar(v) if super::super::ExplainDetail::from_sql_value(v).is_some())
        }
    };
    if accepted {
        Ok(())
    } else {
        Err(match constraint {
            Constraint::Positive => "Value must be positive",
            Constraint::PowerOfTwo => "Expected a positive power of two",
            Constraint::JoinDistribution => "Expected BROADCAST, PARTITIONED, or AUTOMATIC",
            Constraint::JoinReordering => "Expected NONE, ELIMINATE_CROSS_JOINS, or AUTOMATIC",
            Constraint::ReorderedJoins => "Expected an integer from 2 to 62",
            Constraint::OptimizerRules => "Expected a comma-separated list of optimizer rules",
            Constraint::ExplainDetail => {
                "Expected NORMAL, VERBOSE, CONTRACT, LOGICAL, or LOGICAL_VERBOSE"
            }
            _ => "Value must be non-negative",
        }
        .into())
    }
}
fn bigint_u64(value: Option<u64>) -> Result<Option<SessionPropertyValue>, SessionPropertyError> {
    value
        .map(|v| {
            i64::try_from(v)
                .map(SessionPropertyValue::Bigint)
                .map_err(|_| SessionPropertyError::InvalidDeclaration {
                    detail: "Default exceeds SQL bigint",
                })
        })
        .transpose()
}

// Design: ADR-0298 (docs/adr/ADR-0298-bind-trino-session-properties-to-role-and-query-owners.md)
pub(super) fn system_declarations(
    baseline: &SessionPropertyBaseline,
) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
    use SessionPropertyDefaultSource as Source;
    use SessionPropertyValue as V;
    let execution = SessionExecutionSettings::default();
    let semantics = SqlSemanticSettings::default();
    // Metadata only: never install these defaults as explicit overrides.
    let optimizer = SessionOptimizerSettings::declaration_defaults();
    let mut values = Vec::new();
    macro_rules! declaration {
        ($name:literal, $kind:ident, $default:expr, $description:literal, $constraint:ident, |$state:ident, $value:ident| $project:block) => {{
            values.push(PropertyDeclaration {
                name: $name.into(), value_type: SessionPropertyType::$kind,
                default: $default, description: $description.into(), hidden: false,
                validate: Arc::new(|value, _| check(Constraint::$constraint, value)),
                project: Some(|$state, typed, _| {
                    let V::$kind($value) = typed else { return Err(SessionPropertyError::ProjectionInvariant); };
                    $project
                    Ok(())
                }),
                decoder: PropertyDecoder::Sql,
                support: SessionPropertySupport::Applied,
                check_support: None,
                default_visibility: SessionPropertyDefaultVisibility::Public,
                default_source: SessionPropertyDefaultSource::Product,
            });
        }};
    }
    values.push(PropertyDeclaration {
        name: TIME_ZONE_ID.into(),
        value_type: SessionPropertyType::Varchar,
        default: None,
        description: "Time Zone Id for the current session".into(),
        hidden: true,
        validate: Arc::new(|value, _| match value {
            V::Varchar(zone) if novarocks_scalar_types::TimeZoneKey::parse(zone).is_some() => {
                Ok(())
            }
            _ => Err("Expected a supported time zone".into()),
        }),
        project: Some(|state, value, _| {
            let V::Varchar(zone) = value else {
                return Err(SessionPropertyError::ProjectionInvariant);
            };
            let key = novarocks_scalar_types::TimeZoneKey::parse(zone)
                .ok_or(SessionPropertyError::ProjectionInvariant)?;
            state.time_zone_override = Some(key);
            Ok(())
        }),
        decoder: PropertyDecoder::Sql,
        support: SessionPropertySupport::Applied,
        check_support: None,
        default_visibility: SessionPropertyDefaultVisibility::Public,
        default_source: SessionPropertyDefaultSource::Product,
    });
    declaration!(
        "novarocks_sql_mode",
        Varchar,
        Some(V::Varchar(semantics.sql_mode().assignment().into())),
        "SQL semantic modes",
        Any,
        |state, value| {
            state.sql_semantics = state
                .sql_semantics
                .clone()
                .with_sql_mode(SqlMode::from_assignment(value));
        }
    );
    declaration!(
        "novarocks_explain_detail",
        Varchar,
        Some(V::Varchar(execution.explain_detail().sql_value().into())),
        "Plan detail used by EXPLAIN",
        ExplainDetail,
        |state, value| {
            state.execution_settings.explain_detail =
                super::super::ExplainDetail::from_sql_value(value)
                    .ok_or(SessionPropertyError::ProjectionInvariant)?;
        }
    );
    declaration!(
        "task_concurrency",
        Integer,
        baseline.task_concurrency.map(V::Integer),
        "Requested local parallelism for computation in each task",
        PowerOfTwo,
        |state, value| {
            state.execution_settings.task_concurrency = Some(*value);
        }
    );
    declaration!(
        "max_drivers_per_task",
        Integer,
        None,
        "Maximum active scan splits per task, subject to the worker limit",
        Positive,
        |state, value| {
            state.execution_settings.max_drivers_per_task = Some(*value);
        }
    );
    declaration!(
        "novarocks_disable_optimizer_rules",
        Varchar,
        Some(V::Varchar(optimizer.disabled_rules.join(","))),
        "Comma-separated optimizer rules to disable",
        OptimizerRules,
        |state, value| {
            state
                .optimizer_settings
                .set_disabled_rules(listed_rules(value).map(str::to_owned).collect());
        }
    );
    declaration!(
        "novarocks_enable_eliminate_agg",
        Boolean,
        Some(V::Boolean(optimizer.enable_eliminate_agg)),
        "Eliminate redundant aggregation",
        Any,
        |state, value| {
            state.optimizer_settings.set_enable_eliminate_agg(*value);
        }
    );
    declaration!(
        "novarocks_enable_ukfk_opt",
        Boolean,
        Some(V::Boolean(optimizer.enable_ukfk_opt)),
        "Use unique and foreign key optimization",
        Any,
        |state, value| {
            state.optimizer_settings.set_enable_ukfk_opt(*value);
        }
    );
    declaration!(
        "novarocks_global_runtime_filter_build_max_size",
        Bigint,
        bigint_u64(optimizer.rf_build_max_bytes)?,
        "Runtime filter build maximum size in bytes",
        NonNegative,
        |state, value| {
            state.optimizer_settings.rf_build_max_bytes =
                Some(u64::try_from(*value).map_err(|_| SessionPropertyError::ProjectionInvariant)?);
        }
    );
    declaration!(
        "novarocks_global_runtime_filter_build_min_size",
        Bigint,
        bigint_u64(optimizer.rf_build_min_bytes)?,
        "Runtime filter build minimum size in bytes",
        NonNegative,
        |state, value| {
            state.optimizer_settings.rf_build_min_bytes =
                Some(u64::try_from(*value).map_err(|_| SessionPropertyError::ProjectionInvariant)?);
        }
    );
    declaration!(
        "novarocks_global_runtime_filter_probe_min_size",
        Bigint,
        bigint_u64(optimizer.rf_probe_min_bytes)?,
        "Runtime filter probe minimum size in bytes",
        NonNegative,
        |state, value| {
            state.optimizer_settings.rf_probe_min_bytes =
                Some(u64::try_from(*value).map_err(|_| SessionPropertyError::ProjectionInvariant)?);
        }
    );
    declaration!(
        "novarocks_global_runtime_filter_probe_min_selectivity",
        Double,
        optimizer.rf_probe_min_selectivity.map(V::Double),
        "Runtime filter minimum probe selectivity",
        Any,
        |state, value| {
            state.optimizer_settings.rf_probe_min_selectivity = Some(*value);
        }
    );
    declaration!(
        "novarocks_enable_query_rewrite_table_prune",
        Boolean,
        Some(V::Boolean(optimizer.enable_query_rewrite_table_prune)),
        "Prune tables during query rewrite",
        Any,
        |state, value| {
            state.optimizer_settings.enable_query_rewrite_table_prune = *value;
        }
    );
    declaration!(
        "novarocks_enable_cbo_table_prune",
        Boolean,
        Some(V::Boolean(optimizer.enable_cbo_table_prune)),
        "Prune tables during cost optimization",
        Any,
        |state, value| {
            state.optimizer_settings.enable_cbo_table_prune = *value;
        }
    );
    declaration!(
        "novarocks_enable_table_prune_on_update",
        Boolean,
        Some(V::Boolean(optimizer.enable_table_prune_on_update)),
        "Prune tables during UPDATE planning",
        Any,
        |state, value| {
            state.optimizer_settings.enable_table_prune_on_update = *value;
        }
    );
    declaration!(
        "novarocks_enable_common_subexpr_reuse",
        Boolean,
        optimizer.enable_common_subexpr_reuse.map(V::Boolean),
        "Reuse common subexpressions",
        Any,
        |state, value| {
            state.optimizer_settings.enable_common_subexpr_reuse = Some(*value);
        }
    );
    declaration!(
        "use_partial_topn",
        Boolean,
        optimizer.use_partial_topn.map(V::Boolean),
        "Use partial TopN",
        Any,
        |state, value| {
            state.optimizer_settings.use_partial_topn = Some(*value);
        }
    );
    declaration!(
        "distributed_sort",
        Boolean,
        Some(V::Boolean(baseline.distributed_sort)),
        "Parallelize sort across multiple nodes",
        Any,
        |state, value| {
            state.optimizer_settings.distributed_sort = Some(*value);
        }
    );
    declaration!(
        "skip_redundant_sort",
        Boolean,
        Some(V::Boolean(baseline.skip_redundant_sort)),
        "Skip redundant sort operations",
        Any,
        |state, value| {
            state.optimizer_settings.skip_redundant_sort = Some(*value);
        }
    );
    declaration!(
        "optimize_metadata_queries",
        Boolean,
        Some(V::Boolean(baseline.optimize_metadata_queries)),
        "Enable optimization for metadata queries",
        Any,
        |state, value| {
            state.optimizer_settings.optimize_metadata_queries = Some(*value);
        }
    );
    declaration!(
        "optimize_top_n_ranking",
        Boolean,
        Some(V::Boolean(baseline.optimize_top_n_ranking)),
        "Use top N ranking optimization",
        Any,
        |state, value| {
            state.optimizer_settings.optimize_top_n_ranking = Some(*value);
        }
    );
    declaration!(
        "rewrite_filtering_semi_join_to_inner_join",
        Boolean,
        Some(V::Boolean(baseline.rewrite_filtering_semi_join)),
        "Use ordinary equality for eligible filtering IN subqueries",
        Any,
        |state, value| {
            state
                .optimizer_settings
                .rewrite_filtering_semi_join_to_inner_join = Some(*value);
        }
    );
    declaration!(
        "execution_policy",
        Varchar,
        Some(V::Varchar(baseline.execution_policy.as_ref().into())),
        "Policy used for scheduling query tasks",
        Any,
        |state, value| {
            state.execution_settings.execution_policy = Some(value.as_str().into());
        }
    );
    declaration!(
        "join_distribution_type",
        Varchar,
        Some(V::Varchar(baseline.join_distribution_type.as_str().into())),
        "Join distribution type. Possible values: [BROADCAST, PARTITIONED, AUTOMATIC]",
        JoinDistribution,
        |state, value| {
            state.optimizer_settings.join_distribution_type = Some(
                value
                    .parse()
                    .map_err(|_| SessionPropertyError::ProjectionInvariant)?,
            );
        }
    );
    declaration!(
        "join_reordering_strategy",
        Varchar,
        Some(V::Varchar(
            baseline.join_reordering_strategy.as_str().into()
        )),
        "Join reordering strategy. Possible values: [NONE, ELIMINATE_CROSS_JOINS, AUTOMATIC]",
        JoinReordering,
        |state, value| {
            state.optimizer_settings.join_reordering_strategy = Some(
                value
                    .parse()
                    .map_err(|_| SessionPropertyError::ProjectionInvariant)?,
            );
        }
    );
    declaration!(
        "max_reordered_joins",
        Integer,
        Some(V::Integer(
            i32::try_from(baseline.max_reordered_joins)
                .map_err(|_| SessionPropertyError::ProjectionInvariant)?
        )),
        "The maximum number of joins to reorder as one group in cost-based join reordering",
        ReorderedJoins,
        |state, value| {
            state.optimizer_settings.max_reordered_joins = Some(
                usize::try_from(*value).map_err(|_| SessionPropertyError::ProjectionInvariant)?,
            );
        }
    );
    declaration!(
        "cost_estimation_worker_count",
        Integer,
        None,
        "Set the estimate count of workers while planning",
        Positive,
        |state, value| {
            state.optimizer_settings.cost_estimation_worker_count = Some(*value);
        }
    );
    declaration!(
        "allow_pushdown_into_connectors",
        Boolean,
        Some(V::Boolean(true)),
        "Allow pushdown into connectors",
        Any,
        |state, value| {
            state.optimizer_settings.allow_pushdown_into_connectors = Some(*value);
        }
    );
    declaration!(
        "enable_dynamic_filtering",
        Boolean,
        Some(V::Boolean(baseline.enable_dynamic_filtering)),
        "Enable dynamic filtering for joins",
        Any,
        |state, value| {
            state.optimizer_settings.enable_global_runtime_filter = Some(*value);
        }
    );
    declaration!(
        "novarocks_enable_materialized_view_rewrite",
        Boolean,
        optimizer.enable_materialized_view_rewrite.map(V::Boolean),
        "Enable transparent materialized view rewrite",
        Any,
        |state, value| {
            state.optimizer_settings.enable_materialized_view_rewrite = Some(*value);
        }
    );
    declaration!(
        "novarocks_enable_connector_static_predicate_pushdown",
        Boolean,
        optimizer
            .enable_connector_static_predicate_pushdown
            .map(V::Boolean),
        "Offer static predicates to connectors",
        Any,
        |state, value| {
            state
                .optimizer_settings
                .enable_connector_static_predicate_pushdown = Some(*value);
        }
    );
    declaration!(
        "novarocks_enable_global_runtime_filter_cross_exchange",
        Boolean,
        optimizer.allow_cross_exchange_rf.map(V::Boolean),
        "Place runtime filters across exchange boundaries",
        Any,
        |state, value| {
            state.optimizer_settings.allow_cross_exchange_rf = Some(*value);
        }
    );
    declaration!(
        "hide_inaccessible_columns",
        Boolean,
        Some(V::Boolean(baseline.hide_inaccessible_columns)),
        "When enabled non-accessible columns are silently filtered from results from SELECT * statements",
        Any,
        |state, value| {
            state.sql_semantics = state
                .sql_semantics
                .clone()
                .with_hide_inaccessible_columns(*value);
        }
    );
    declaration!(
        "max_recursion_depth",
        Integer,
        Some(V::Integer(baseline.max_recursion_depth)),
        "Maximum recursive CTE expansion depth",
        Positive,
        |state, value| {
            state.sql_semantics = state
                .sql_semantics
                .clone()
                .with_recursive_cte_max_depth(*value);
        }
    );
    declaration!(
        "required_workers_count",
        Integer,
        Some(V::Integer(
            i32::try_from(baseline.worker_wait.required().get())
                .map_err(|_| SessionPropertyError::ProjectionInvariant)?
        )),
        "Minimum number of active workers that must be available before the query will start",
        Positive,
        |state, value| {
            let required = u32::try_from(*value)
                .ok()
                .and_then(NonZeroU32::new)
                .ok_or(SessionPropertyError::ProjectionInvariant)?;
            let settings = &mut state.execution_settings;
            settings.worker_wait = settings.worker_wait.clone().with_required(required);
        }
    );
    for property in &mut values {
        match property.name.as_str() {
            "task_concurrency" => {
                property.default_visibility = baseline.task_concurrency_visibility;
                property.default_source = Source::Deployment("task.concurrency");
            }
            "required_workers_count" => {
                property.default_visibility = baseline.required_workers_visibility;
                property.default_source = Source::Deployment("query-manager.required-workers");
            }
            "hide_inaccessible_columns" => {
                property.default_visibility = baseline.hide_inaccessible_columns_visibility;
                property.default_source = Source::Deployment("hide-inaccessible-columns");
                if baseline.hide_inaccessible_columns {
                    property.validate = Arc::new(|value, _| {
                        if matches!(value, V::Boolean(false)) {
                            return Err(
                                "Cannot disable hide_inaccessible_columns when it is enabled on the server"
                                    .into(),
                            );
                        }
                        Ok(())
                    });
                }
            }
            "max_recursion_depth" => {
                property.default_visibility = baseline.max_recursion_depth_visibility;
                property.default_source = Source::Deployment("max-recursion-depth");
            }
            "cost_estimation_worker_count"
            | "use_partial_topn"
            | "allow_pushdown_into_connectors" => property.hidden = true,
            "rewrite_filtering_semi_join_to_inner_join" => {
                property.default_visibility = baseline.rewrite_filtering_semi_join_visibility;
                property.default_source =
                    Source::Deployment("optimizer.rewrite-filtering-semi-join-to-inner-join");
            }
            "execution_policy" => {
                property.default_visibility = baseline.execution_policy_visibility;
                property.default_source = Source::Deployment("query.execution-policy");
            }
            "join_distribution_type" => {
                property.default_visibility = baseline.join_distribution_type_visibility;
                property.default_source = Source::Deployment("join-distribution-type");
            }
            "join_reordering_strategy" => {
                property.default_visibility = baseline.join_reordering_strategy_visibility;
                property.default_source = Source::Deployment("optimizer.join-reordering-strategy");
            }
            "max_reordered_joins" => {
                property.default_visibility = baseline.max_reordered_joins_visibility;
                property.default_source = Source::Deployment("optimizer.max-reordered-joins");
            }
            "distributed_sort" => {
                property.default_visibility = baseline.distributed_sort_visibility;
                property.default_source = Source::Deployment("distributed-sort");
            }
            "skip_redundant_sort" => {
                property.default_visibility = baseline.skip_redundant_sort_visibility;
                property.default_source = Source::Deployment("optimizer.skip-redundant-sort");
            }
            "optimize_metadata_queries" => {
                property.default_visibility = baseline.optimize_metadata_queries_visibility;
                property.default_source = Source::Deployment("optimizer.optimize-metadata-queries");
            }
            "optimize_top_n_ranking" => {
                property.default_visibility = baseline.optimize_top_n_ranking_visibility;
                property.default_source = Source::Deployment("optimizer.optimize-top-n-ranking");
            }
            "enable_dynamic_filtering" => {
                property.default_visibility = baseline.enable_dynamic_filtering_visibility;
                property.default_source = Source::Deployment("enable-dynamic-filtering");
            }
            _ => {}
        }
    }
    // Admission reads the signed override directly. Only entering a queue
    // requires a positive value, and FIFO ordering is independent of it.
    values.push(PropertyDeclaration::catalog(
        QUERY_PRIORITY,
        SessionPropertyType::Integer,
        Some(V::Integer(QueryPriority::DEFAULT.value)),
        "Query priority. Must be positive when entering a queue",
        false,
        |value| check(Constraint::Any, value),
    )?);
    let mut run_time = PropertyDeclaration::catalog(
        "query_max_run_time",
        SessionPropertyType::Varchar,
        Some(V::Varchar(baseline.query_max_run_time_display.clone())),
        "Maximum run time of a query, including queueing",
        false,
        |_| Ok(()),
    )?
    .with_default_source(Source::Deployment("query.max-run-time"))
    .with_default_visibility(baseline.query_max_run_time_visibility);
    run_time.decoder = PropertyDecoder::Duration;
    run_time.project = Some(|state, _, decoded| {
        let PropertyDomainValue::Duration { rounded, .. } = decoded else {
            return Err(SessionPropertyError::ProjectionInvariant);
        };
        state.execution_settings.set_query_max_run_time(rounded);
        Ok(())
    });
    let mut planning_time = PropertyDeclaration::catalog(
        "query_max_planning_time",
        SessionPropertyType::Varchar,
        Some(V::Varchar(baseline.query_max_planning_time.to_string())),
        "Maximum planning time of a query",
        false,
        |_| Ok(()),
    )?
    .with_default_source(Source::Deployment("query.max-planning-time"))
    .with_default_visibility(baseline.query_max_planning_time_visibility);
    planning_time.decoder = PropertyDecoder::Duration;
    planning_time.project = Some(|state, _, decoded| {
        let PropertyDomainValue::Duration { parsed, rounded } = decoded else {
            return Err(SessionPropertyError::ProjectionInvariant);
        };
        state
            .execution_settings
            .set_query_max_planning_time(PlanningTimeLimit::new(rounded, parsed.canonical_text()));
        Ok(())
    });
    let mut worker_wait = PropertyDeclaration::catalog(
        "required_workers_max_wait_time",
        SessionPropertyType::Varchar,
        Some(V::Varchar(baseline.worker_wait.max_wait_text().to_owned())),
        "Maximum time to wait for minimum number of workers before the query is failed",
        false,
        |_| Ok(()),
    )?
    .with_default_source(Source::Deployment(
        "query-manager.required-workers-max-wait",
    ))
    .with_default_visibility(baseline.required_workers_max_wait_visibility);
    worker_wait.decoder = PropertyDecoder::Duration;
    worker_wait.project = Some(|state, _, decoded| {
        let PropertyDomainValue::Duration { parsed, .. } = decoded else {
            return Err(SessionPropertyError::ProjectionInvariant);
        };
        let settings = &mut state.execution_settings;
        settings.worker_wait = settings
            .worker_wait
            .clone()
            .with_max_wait(parsed)
            .map_err(|_| SessionPropertyError::ProjectionInvariant)?;
        Ok(())
    });
    let mut broadcast_size = PropertyDeclaration::catalog(
        "join_max_broadcast_table_size",
        SessionPropertyType::Varchar,
        Some(V::Varchar(baseline.join_max_broadcast_table_size_display.clone())),
        "Maximum estimated size of a table that can be broadcast when using automatic join type selection",
        false,
        |_| Ok(()),
    )?
    .with_default_source(Source::Deployment("join-max-broadcast-table-size"))
    .with_default_visibility(baseline.join_max_broadcast_table_size_visibility);
    broadcast_size.decoder = PropertyDecoder::DataSize;
    broadcast_size.project = Some(|state, _, decoded| {
        let PropertyDomainValue::DataSize(bytes) = decoded else {
            return Err(SessionPropertyError::ProjectionInvariant);
        };
        state.optimizer_settings.join_max_broadcast_table_size_bytes = Some(bytes as u64);
        Ok(())
    });
    let mut memory = PropertyDeclaration::catalog(
        "query_max_memory_per_node",
        SessionPropertyType::Varchar,
        None,
        "Maximum user memory a query may use on each execution node",
        true,
        |_| Ok(()),
    )?
    .with_default_source(Source::ExecutionNode("query.max-memory-per-node"))
    .with_default_visibility(SessionPropertyDefaultVisibility::ExecutionNode);
    memory.decoder = PropertyDecoder::DataSize;
    memory.project = Some(|state, _, decoded| {
        let PropertyDomainValue::DataSize(bytes) = decoded else {
            return Err(SessionPropertyError::ProjectionInvariant);
        };
        state
            .execution_settings
            .set_query_mem_limit_bytes(bytes)
            .map_err(SessionPropertyError::SettingProjection)
    });
    values.extend([run_time, planning_time, worker_wait, broadcast_size, memory]);
    values.extend(cluster_memory_properties(baseline)?);
    super::trino_484::append_system_properties(&mut values);
    Ok(values)
}

pub(super) fn cluster_memory_properties(
    baseline: &SessionPropertyBaseline,
) -> Result<[PropertyDeclaration; 2], SessionPropertyError> {
    // Each SET replaces the previous input and is bounded by the original
    // deployment value, independently of the other effective limit.
    fn capped(
        state: &SessionSqlState,
        decoded: PropertyDomainValue,
        limit: fn(super::super::ClusterMemoryLimits) -> u64,
    ) -> Result<u64, SessionPropertyError> {
        let PropertyDomainValue::DataSize(bytes) = decoded else {
            return Err(SessionPropertyError::ProjectionInvariant);
        };
        let deployment = state
            .property_baseline
            .as_ref()
            .map(|b| b.cluster_memory)
            .unwrap_or_default();
        Ok(limit(deployment).min(bytes as u64))
    }

    let memory = |name: &'static str,
                  key,
                  bytes,
                  visibility,
                  description: &'static str,
                  project: Projector| {
        let mut property = PropertyDeclaration::catalog(
            name,
            SessionPropertyType::Varchar,
            Some(SessionPropertyValue::Varchar(format!("{bytes}B"))),
            description,
            true,
            |_| Ok(()),
        )?
        .with_default_source(SessionPropertyDefaultSource::Deployment(key))
        .with_default_visibility(visibility);
        property.decoder = PropertyDecoder::DataSize;
        property.project = Some(project);
        Ok::<_, SessionPropertyError>(property)
    };

    Ok([
        memory(
            "query_max_memory",
            "query.max-memory",
            baseline.cluster_memory.user_bytes,
            baseline.user_memory_visibility,
            "Maximum user memory a query may use across execution nodes",
            |state, _, decoded| {
                state.execution_settings.cluster_memory.user_bytes =
                    capped(state, decoded, |limits| limits.user_bytes)?;
                Ok(())
            },
        )?,
        memory(
            "query_max_total_memory",
            "query.max-total-memory",
            baseline.cluster_memory.total_bytes,
            baseline.total_memory_visibility,
            "Maximum total memory a query may use across execution nodes",
            |state, _, decoded| {
                state.execution_settings.cluster_memory.total_bytes =
                    capped(state, decoded, |limits| limits.total_bytes)?;
                Ok(())
            },
        )?,
    ])
}
