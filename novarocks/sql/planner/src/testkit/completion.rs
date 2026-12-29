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

//! Inputs for the compiler's public completion tests and its internal observers.

use std::sync::Arc;

use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};
use novarocks_scalar_types::FunctionValueType;

use crate::catalog::{SqlViewColumn, SqlViewDefinition};
use crate::compiler::{
    CatalogRelationNeed, CompletionLimits, DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings,
    SqlCompileControl, SqlCompileIntent, SqlCompletedExplainProfile, SqlCompletedPlan,
    SqlExplainFragmentMetrics, SqlExplainNodeKey, SqlExplainObservation, SqlExplainOperatorMetrics,
    SqlFinalPlanCompileRequest, SqlFunctionCatalog, SqlPlanningEnvironment, SqlSessionContext,
    SqlStatementInput,
};

pub fn request(
    authors: Arc<PureEngineFunctionCatalog>,
    sql: &str,
    intent: SqlCompileIntent,
) -> SqlFinalPlanCompileRequest {
    driver_request(
        authors,
        sql,
        intent,
        false,
        SqlCompileControl::unbounded(),
        DEFAULT_COMPLETION_LIMITS,
    )
}

/// Exercise the driver's observation rounds without folding away the source.
pub fn driver_request(
    authors: Arc<PureEngineFunctionCatalog>,
    sql: &str,
    intent: SqlCompileIntent,
    mv_enabled: bool,
    control: SqlCompileControl,
    limits: CompletionLimits,
) -> SqlFinalPlanCompileRequest {
    let optimizer_settings = SessionOptimizerSettings {
        enable_materialized_view_rewrite: Some(mv_enabled),
        disabled_rules: vec!["FoldConstant".into()],
        ..SessionOptimizerSettings::default()
    };
    plan_request(
        authors,
        sql,
        intent,
        17,
        optimizer_settings,
        control,
        limits,
    )
}

/// Keep folding enabled for display and generated SQL inputs.
pub fn display_request(
    authors: Arc<PureEngineFunctionCatalog>,
    sql: &str,
    intent: SqlCompileIntent,
    version_byte: u8,
    control: SqlCompileControl,
) -> SqlFinalPlanCompileRequest {
    let optimizer_settings = SessionOptimizerSettings {
        enable_materialized_view_rewrite: Some(false),
        ..SessionOptimizerSettings::default()
    };
    plan_request(
        authors,
        sql,
        intent,
        version_byte,
        optimizer_settings,
        control,
        DEFAULT_COMPLETION_LIMITS,
    )
}

pub(crate) fn plan_request(
    authors: Arc<PureEngineFunctionCatalog>,
    sql: &str,
    intent: SqlCompileIntent,
    version_byte: u8,
    optimizer_settings: SessionOptimizerSettings,
    control: SqlCompileControl,
    limits: CompletionLimits,
) -> SqlFinalPlanCompileRequest {
    SqlFinalPlanCompileRequest::new(
        PlanVersionId::try_new([version_byte; 16]).expect("plan version"),
        SqlStatementInput::parsed_query(Box::new(
            novarocks_sql_parser::parser::parse_query(sql).expect("test query parses"),
        )),
        intent,
        SqlSessionContext {
            sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
            current_catalog: Some("iceberg".to_string()),
            current_database: "db".to_string(),
            optimizer_settings,
        },
        SqlPlanningEnvironment::Distributed,
        SqlFunctionCatalog::snapshot(authors.metadata()),
        authors,
        super::test_constant_policy(),
        control,
        novarocks_physical_plan::PipelineDopRequest {
            requested: 1,
            domain: PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
        },
        limits,
    )
}

pub fn exact_profile(
    completed: &SqlCompletedPlan,
    operator_metrics: SqlExplainObservation<SqlExplainOperatorMetrics>,
    fragment_metrics: SqlExplainObservation<SqlExplainFragmentMetrics>,
) -> SqlCompletedExplainProfile {
    let operators = completed
        .plan()
        .fragments()
        .iter()
        .flat_map(|(fragment_id, fragment)| {
            fragment.nodes().keys().map(|node_id| {
                (
                    SqlExplainNodeKey::new(*fragment_id, *node_id),
                    operator_metrics.clone(),
                )
            })
        })
        .collect();
    let fragments = completed
        .plan()
        .fragments()
        .keys()
        .map(|fragment_id| (*fragment_id, fragment_metrics))
        .collect();
    SqlCompletedExplainProfile::try_new(completed.plan().version(), operators, fragments)
        .expect("exact profile")
}

pub fn view_definition(need: &CatalogRelationNeed, sql: &str) -> Arc<SqlViewDefinition> {
    Arc::new(SqlViewDefinition {
        materialized: false,
        execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
        identity: need.relation().clone(),
        origin: crate::catalog::SqlViewOrigin::Session,
        dialect: crate::catalog::SqlViewDialect::Trino,
        version: "immutable-version-1".into(),
        raw_sql: sql.into(),
        default_catalog: need.relation().catalog.as_str().into(),
        default_database: need.relation().namespace.as_str().into(),
        columns: vec![SqlViewColumn {
            name: "x".into(),
            value_type: FunctionValueType::new(arrow::datatypes::DataType::Int64, true),
        }]
        .into(),
    })
}

pub fn selection_reference_facts() -> crate::planning::catalog::SqlTimeTravelReferenceMetadataFacts
{
    use crate::planning::catalog::*;
    SqlTimeTravelReferenceMetadataFacts::try_new(
        vec![10, 20],
        vec![
            SqlTimeTravelSnapshotLogFacts::new(10, 1000),
            SqlTimeTravelSnapshotLogFacts::new(20, 2000),
        ],
        vec![
            SqlTimeTravelNamedReferenceFacts::try_new(
                "backup".into(),
                SqlTimeTravelReferenceKind::Tag,
                10,
            )
            .unwrap(),
        ],
        Some(20),
    )
    .unwrap()
}
