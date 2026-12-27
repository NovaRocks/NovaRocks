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

#[cfg(test)]
#[path = "completion_facts/planning_cpu.rs"]
mod map64_planning_worker_tests;
use novarocks_query::planning_cpu;
#[cfg(test)]
mod system_source;
#[cfg(test)]
use novarocks_query::preparation::SystemTableSourcePolicy;

pub(crate) use planning_cpu::{
    CompletedReadCpuInput, CoordinatorPlanningCpuSource, LogicalFinishInput, ReadEncodingInput,
    ReadEncodingPurpose, TableChangesPreparationInput, TableChangesPreparationTarget,
};

pub(crate) use novarocks_query::completion_custody::{CoordinatorCompletionCustody, ShowInput};

/// Borrow the original Connector and pure CPU sources for one completion.
pub(crate) struct CoordinatorCompletionPorts<'a> {
    pub(crate) connector: &'a CoordinatorCompletionCustody,
    pub(crate) cpu: &'a Arc<CoordinatorPlanningCpuSource>,
}

use std::sync::Arc;
pub(crate) mod write;
pub(crate) use novarocks_catalog::completion_facts::{
    check_access_record, install_coordinator_fact_source, wait_for_access,
};
pub(crate) type CompletionFactOwners = novarocks_catalog::completion_facts::CompletionFactOwners<
    novarocks_mv::rewrite_index::RewriteIndex,
>;
pub(crate) type StatementFactScope = novarocks_catalog::completion_facts::StatementFactScope<
    novarocks_mv::rewrite_index::RewriteIndex,
>;
#[cfg(test)]
pub(crate) use novarocks_mv::catalog_views::CoordinatorCatalogFacts;
#[cfg(test)]
pub(crate) type CoordinatorStatisticsFacts =
    novarocks_catalog::completion_facts::CoordinatorStatisticsFacts<
        novarocks_mv::rewrite_index::RewriteIndex,
    >;
#[cfg(test)]
use novarocks_catalog::completion_facts::statement_fact_source;
#[cfg(test)]
use novarocks_catalog::query_materializer::catalog_fact_from;
/// Only the FE's ordinary Apply envelope is known before placement. The actual
/// operation and the peer's receive limit remain transport responsibilities.
pub(crate) fn read_apply_operations_bytes(
    limits: novarocks_rpc_codec::TransportMessageLimits,
) -> Result<usize, &'static str> {
    novarocks_coordinator_rpc::transport::apply_operations_max_bytes(
        limits,
        novarocks_coordinator_rpc::wire::apply_method(false),
    )
    .ok_or("Apply request limit cannot hold its response limit field")
}

#[cfg(test)]
mod tests {
    use novarocks_catalog_types::naming::TableIdentity;
    use novarocks_sql::compiler::{CatalogLookupTarget, CatalogRelationOutcome, fixtures};
    use novarocks_sql::planning::catalog::TableLookupMode;

    use super::*;

    fn a_need() -> CatalogRelationNeed {
        fixtures::catalog_relation_need(
            1,
            TableIdentity::new("iceberg", "db", "orders"),
            CatalogLookupTarget::Table {
                mode: TableLookupMode::SchemaOnly,
            },
        )
        .expect("catalog relation need")
    }

    #[tokio::test]
    async fn owner_source_failure_and_cancellation_are_not_permission_denials() {
        use novarocks_access_control::AccessError;
        use novarocks_access_control_testkit::TestUserGroups;
        use novarocks_query::admitted_query_context::ViewOwners;

        let source = TestUserGroups::default();
        let owner: Arc<str> = "etl".into();
        let owners = ViewOwners::default();
        let stop = novarocks_resource_api::stop::StopSource::new();
        source.groups.lock().unwrap().insert(
            "etl".into(),
            Err(AccessError::SourceUnavailable("groups offline".into())),
        );
        let token = stop.view();
        let check = || {
            wait_for_access(
                &token,
                novarocks_sql_parser::SYNTHETIC,
                owners.resolve(&source, &owner),
            )
        };
        assert!(
            matches!(check().await, Err(SqlCompileError::Compilation(reason)) if reason == "groups offline")
        );
        let (start, entered) = tokio::sync::oneshot::channel();
        *source.pending.lock().unwrap() = Some(start);
        let (result, _) = tokio::join!(check(), async {
            entered.await.unwrap();
            stop.request_stop();
        });
        assert!(matches!(result, Err(SqlCompileError::Cancelled)));
        assert_eq!(*source.calls.lock().unwrap(), ["etl", "etl"]);
    }

    /// A relation that is not there is a fact about the query. The compiler
    /// can act on it - a missing table is an error it raises itself, with the
    /// name it asked about.
    #[test]
    fn an_absent_relation_becomes_a_fact() {
        let need = a_need();
        let fact = catalog_fact_from(&need, Err(CatalogResolutionError::missing("no such table")))
            .expect("absence is an answer");
        assert!(matches!(
            fact.outcome(),
            CatalogRelationOutcome::Missing { .. }
        ));
        assert_eq!(fact.relation(), need.relation());
    }

    /// A catalog that could not say is a fact about this process, and it must
    /// not become the other one. Flattened into absence, a query over a
    /// healthy table would report that the table does not exist for as long as
    /// its catalog was unreachable.
    #[test]
    fn a_catalog_that_could_not_answer_fails_the_query() {
        let error = catalog_fact_from(
            &a_need(),
            Err(CatalogResolutionError::failed("REST timeout")),
        )
        .expect_err("a catalog that could not say has answered nothing");
        assert!(error.to_string().contains("REST timeout"), "{error}");
    }

    #[test]
    fn a_connector_source_is_not_an_absent_relation_or_a_string_failure() {
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        let original = CompileControlError::from_domain(LayoutResourceError::SourceModel);
        let error = catalog_fact_from(
            &a_need(),
            Err(CatalogResolutionError::from_connector(
                novarocks_connector_types::ConnectorError::compile_interruption(original.clone()),
            )),
        )
        .expect_err("the original connector refusal is not a catalog fact");
        assert_eq!(
            error,
            novarocks_sql::compiler::SqlCompileError::from(original)
        );
        let novarocks_sql::compiler::SqlCompileError::CompilationSource(source) = error else {
            panic!("original domain source");
        };
        assert_eq!(
            source.downcast_ref::<LayoutResourceError>(),
            Some(&LayoutResourceError::SourceModel)
        );
    }
}

#[cfg(test)]
mod held_port_tests;

#[cfg(test)]
use {
    crate::catalog_application::query_bindings::QueryTableBindingStore,
    async_trait::async_trait,
    novarocks_catalog::{CatalogApplicationPort, ConnectorControlHost},
    novarocks_connector_api::connector::ConnectorRequestContext,
    novarocks_query::{
        admitted_query_context::QueryResultCapacityBinding,
        blocking_io::ConnectorBlockingIoSupervisor,
        preparation::{
            CatalogFactPort, bindings::CatalogResolutionError,
            unified_statistics::UnifiedStatisticsResolver,
        },
    },
    novarocks_sql::compiler::{CatalogRelationNeed, SqlCompileError},
};
