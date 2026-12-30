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
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_coordination_types::ExecutionEffect;
use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};
use novarocks_query::api::QueryExecutionKind;
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query::preparation::{
    CompletedPhysicalPlanCandidate, ExecutionResourceRequirements, FrozenCostEstimate,
    FrozenEstimateUnknownReason, FrozenExecutionDescription, OutputContract,
};
use novarocks_query::{
    identity::StatementIdentity,
    query_control::{
        ClientQueryRegistration, ClientQueryStart, ClientQueryTime, QueryApplicationControl,
    },
    session_control::{
        GovernedQueryStatementOwner, QueryControlService, QuerySessionLease, SessionIdentity,
    },
};
use novarocks_query_admission::AdmissionConfig;
use novarocks_sql::compiler::{
    DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileControl, SqlCompileIntent,
    SqlCompileProgress, SqlCompiler, SqlFinalPlanCompileRequest, SqlPlanningEnvironment,
    SqlSessionContext, SqlStatementInput,
};
use std::sync::Arc;
pub(super) fn table_free_sql(sql: &str) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    table_free_sql_with(sql, SqlCompileControl::unbounded())
}

pub(super) fn table_free_sql_with(
    sql: &str,
    control: SqlCompileControl,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    let functions = novarocks_functions::testkit::installed_bundles(&[
        &novarocks_collection_functions::CollectionFunctions,
    ]);
    let request = SqlFinalPlanCompileRequest::new(
        PlanVersionId::try_new([91; 16]).unwrap(),
        SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query(sql)),
        SqlCompileIntent::Query,
        SqlSessionContext {
            sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            current_catalog: None,
            current_database: "fixture".into(),
            optimizer_settings: SessionOptimizerSettings {
                enable_materialized_view_rewrite: Some(false),
                enable_common_subexpr_reuse: Some(false),
                ..SessionOptimizerSettings::default()
            },
        },
        SqlPlanningEnvironment::Distributed,
        novarocks_sql::compiler::SqlFunctionCatalog::snapshot(functions.metadata()),
        functions,
        // Explicit fixture admission; neither capacity grant nor defaults.
        novarocks_constant_types::ConstantValidation::bounded(
            novarocks_constant_types::ConstantPolicy {
                max_rows: 64,
                max_array_nodes: 1024,
                max_logical_elements: 4096,
                max_retained_buffer_bytes: 1 << 20,
                max_type_depth: 64,
                max_type_nodes: 4096,
                max_dictionary_depth: 64,
                max_metadata_bytes: 1 << 20,
                max_library_validation_work: 1 << 20,
                max_library_validation_bytes: 1 << 20,
            },
        ),
        control.clone(),
        novarocks_physical_plan::PipelineDopRequest {
            requested: 1,
            domain: PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
        },
        DEFAULT_COMPLETION_LIMITS,
    );
    match SqlCompiler::start(request.try_into_completion().unwrap(), &control).unwrap() {
        SqlCompileProgress::Complete(completed) => completed.into_plan(),
        SqlCompileProgress::Incomplete(need) => {
            panic!("table-free original fixture unexpectedly asks for facts: {need:?}")
        }
    }
}

pub(super) fn freeze_root_purpose(
    candidate: CompletedPhysicalPlanCandidate,
) -> CompletedPhysicalPlanCandidate {
    // Borrow the same SQL-owned public declaration before publishing any
    // candidate aliases. This is the application completion's real purpose
    // handoff; neither the caller's possibly wrong output nor Arrow authors it.
    let render = novarocks_sql::compiler::client_render_schema_from_port(
        candidate.original_public_result_port(),
        novarocks_sql::compiler::RenderFamilyRequest::TrinoJson(
            &novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            },
        ),
    )
    .expect("original public client-row declaration");
    candidate
        .freeze_root_output(novarocks_result_types::FrozenRootOutput::ClientRows(render))
        .expect("same completed source freezes its root purpose before aliases")
}

pub(super) fn freeze(
    candidate: CompletedPhysicalPlanCandidate,
    output: OutputContract,
) -> Result<FrozenExecutionDescription, String> {
    let version = candidate.plan().version();
    let scans = candidate
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| {
            fragment
                .nodes()
                .values()
                .filter(|&node| {
                    matches!(&node.kind, novarocks_physical_plan::NodeKind::Scan { .. })
                })
                .map(|node| {
                    novarocks_coordination::PlanScanIdentity::new(
                        novarocks_coordination::PlanSeal::Version(version),
                        fragment.id().get(),
                        i32::try_from(node.id.get()).unwrap(),
                    )
                })
        })
        .collect();
    FrozenExecutionDescription::for_completed_plan(
        QueryExecutionKind::Read,
        candidate,
        scans,
        output,
        ExecutionEffect::None,
        Vec::new(),
        FrozenCostEstimate::unknown(FrozenEstimateUnknownReason::NotProjected),
        ExecutionResourceRequirements::unknown(FrozenEstimateUnknownReason::NotProjected),
    )
}

pub(super) fn governed_control() -> (
    Arc<QueryApplicationControl>,
    QueryControlService,
    StatementService,
) {
    let process = CoordinatorProcessId::try_from_bytes([
        0, 0, 0, 0, 0, 1, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 1,
    ])
    .unwrap();
    let control = Arc::new(QueryApplicationControl::new(process));
    let service = QueryControlService::new(control.clone());
    let workload = StatementService::new(
        AdmissionConfig {
            query_concurrency_limit: 1,
            ..Default::default()
        },
        std::task::Waker::wake,
    )
    .unwrap();
    workload.admission.open();
    (control, service, workload)
}

pub(super) async fn active_client_statement(
    service: &QueryControlService,
    workload: &StatementService,
) -> (
    ClientQueryRegistration,
    QuerySessionLease,
    GovernedQueryStatementOwner,
) {
    let user = StatementIdentity::declared("guest").unwrap();
    let registration = service
        .register_client_query(
            service.mint_client_query_id(),
            user.clone(),
            Default::default(),
            None,
            ClientQueryTime::now(),
        )
        .unwrap();
    let ClientQueryStart::Claimed(claim) =
        service.claim_client_query(&registration, ClientQueryTime::now())
    else {
        panic!("claim")
    };
    let lease = service
        .register_claimed_session(
            SessionIdentity::client_statement(registration.id().clone(), user),
            claim,
        )
        .unwrap();
    let statement = service
        .begin_queued_governed_query_statement(lease.token(), &workload.clone(), None, None, None)
        .await
        .unwrap();
    (registration, lease, statement)
}
