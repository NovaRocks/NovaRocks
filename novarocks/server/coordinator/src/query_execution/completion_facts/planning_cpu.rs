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

use super::CoordinatorPlanningCpuSource;
use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};
use novarocks_query::{
    blocking_io::ConnectorOperationJob,
    preparation::{FinalPlanCompletionError, SqlCompletionCpuPort},
};
use novarocks_sql::compiler::{
    DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileIntent, SqlStatementInput,
};
use novarocks_sql::compiler::{
    SqlCompileControl, SqlCompileProgress, SqlFactBatch, SqlFinalPlanCompileRequest,
    SqlPlanningEnvironment, SqlPlanningProgress, SqlSessionContext,
};
use std::sync::Arc;

fn request() -> SqlFinalPlanCompileRequest {
    // Each installed aggregate creates one semantic Map level. The
    // backend plan obtains the complete declaration through real SQL.
    let mut sql = "SELECT 7 AS m".to_owned();
    for level in 0..63 {
        sql = format!("SELECT map_agg(1, m) AS m FROM ({sql}) q{level}");
    }
    let query = novarocks_sql_parser::parser::parse_query(&sql).unwrap();
    use crate::fixtures::functions::{Aggregate, installed};
    let sealed = installed(&[&Aggregate]);
    SqlFinalPlanCompileRequest::new(
        PlanVersionId::try_new([43; 16]).unwrap(),
        SqlStatementInput::parsed_query(Box::new(query)),
        SqlCompileIntent::Query,
        SqlSessionContext {
            sql_semantics: Default::default(),
            current_catalog: None,
            current_database: "db".into(),
            optimizer_settings: SessionOptimizerSettings {
                disabled_rules: vec!["FoldConstant".into()],
                enable_materialized_view_rewrite: Some(false),
                ..Default::default()
            },
        },
        SqlPlanningEnvironment::Distributed,
        novarocks_sql::compiler::SqlFunctionCatalog::snapshot(sealed.metadata()),
        sealed,
        crate::application::test_constant_policy(),
        SqlCompileControl::unbounded(),
        novarocks_physical_plan::PipelineDopRequest {
            requested: 1,
            domain: PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
        },
        DEFAULT_COMPLETION_LIMITS,
    )
}

fn verify_on_original_cpu(input: &mut Option<SqlPlanningProgress>) -> Option<()> {
    assert!(
        std::thread::current()
            .name()
            .expect("named dispatcher")
            .starts_with("dispatcher-query-")
    );
    let SqlPlanningProgress::Step(SqlCompileProgress::Complete(completed)) =
        input.take().expect("original completion moved once")
    else {
        panic!("source-free derived maps must not request catalog observations");
    };
    let result = completed.plan().result_port().unwrap();
    assert_eq!(result.fields.len(), 1);
    let value = &result.fields[0].ty;
    use arrow::datatypes::{DataType, Field};
    use novarocks_scalar_types::{
        ArrowTypeProfile, MAX_CANONICAL_ARROW_TYPE_PATH_DEPTH, MAX_VALUE_TYPE_DEPTH,
        ValueTypeError, validate_arrow_layout_structure_observed,
        visit_arrow_layout_nodes_observed,
    };

    assert_eq!(value.value_type().depth(), MAX_VALUE_TYPE_DEPTH);
    let mut physical_depth = 0;
    visit_arrow_layout_nodes_observed::<ValueTypeError>(
        value.data_type(),
        ArrowTypeProfile::Physical,
        |_, depth| {
            physical_depth = physical_depth.max(depth.physical());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(physical_depth, MAX_CANONICAL_ARROW_TYPE_PATH_DEPTH);
    let too_deep = DataType::List(Arc::new(Field::new(
        "item",
        value.data_type().clone(),
        true,
    )));
    assert!(matches!(
        validate_arrow_layout_structure_observed::<ValueTypeError>(&too_deep, |_| Ok(())),
        Err(ValueTypeError::TooDeep)
    ));
    novarocks_physical_plan::validate_plan(completed.plan()).unwrap();
    // Validation and final deep-plan destruction use the same production
    // CPU worker owner; no deep plan is returned to the Rust test thread.
    drop(completed);
    Some(())
}

#[tokio::test]
async fn public_sql_derived_map64_preserves_the_original_worker_and_type_depth_limits() {
    let (mut owners, _supervisor) = crate::task_execution::blocking_io::tests::original_executors(
        tokio::runtime::Handle::current(),
    );
    let planning = CoordinatorPlanningCpuSource::new(owners.dispatcher());
    owners
        .dispatcher()
        .submitter()
        .fail_next_thread_spawn_for_test(std::io::Error::from_raw_os_error(35));
    let Err(FinalPlanCompletionError::Source { source: error }) =
        planning.start(request()).await.unwrap()
    else {
        panic!("thread spawn refusal belongs to the original SQL planning result");
    };
    use novarocks_failure_types::FailureProjection;
    assert_eq!(
        error.failure_fact(),
        novarocks_query::execution_error::QueryFailureReason::ExecutorThreadSpawnFailed
            .failure_fact()
    );
    assert!(planning.local_health_failure().is_none());
    // This is the real FE SqlCompletionCpuPort implementation and its
    // preserving CPU receipt, using the production 16MiB worker factory.
    let progress = planning
        .start(request())
        .await
        .expect("original planning worker health")
        .expect("public SQL completion");
    let SqlCompileProgress::Incomplete(bound) = progress else {
        panic!("logical planning must wait for the access step");
    };
    let novarocks_sql::compiler::SqlNeedBatch::RelationAccess { id, .. } = bound.needs() else {
        panic!("source-free derived maps must not request catalog observations");
    };
    let access = SqlFactBatch::RelationAccess(*id);
    let progress = planning
        .finish(bound, access, SqlCompileControl::unbounded())
        .await
        .expect("original planning worker health")
        .expect("public SQL completion");
    let mut validation = ConnectorOperationJob::prepare_planning_round(
        &owners.dispatcher(),
        Some(progress),
        verify_on_original_cpu,
    );
    let mut result = None;
    validation.finish_in(&mut result).await;
    result
        .expect("same original validation output")
        .expect("validation worker health");
    assert!(validation.actual_exit_observed());
    assert!(!validation.input_or_value_retained());
    planning.close().await.expect("original planning CPU close");
    drop(validation);
    drop(planning);
    owners.shutdown().await;
}
