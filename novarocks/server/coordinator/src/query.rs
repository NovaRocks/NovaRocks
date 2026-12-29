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

//! Compose the product services used by admitted statements.

use novarocks_catalog::{
    command::CatalogCommandExecutor, iceberg_ref_command::IcebergRefCommandExecutor,
};
use novarocks_query::{
    cpu::DispatchExecutor, sql::ProductCommandRouter, view::command::ViewCommandExecutor,
};
use novarocks_statistics::command::StatisticsCommandExecutor;
use std::sync::Arc;
#[cfg(test)]
use {
    crate::query::compiler::CoordinatorQueryCompilerError,
    novarocks_cluster_types::ClusterRole,
    novarocks_coordination::WorkerTopologyService,
    novarocks_query::admitted_query_context::RequestAdmission,
    novarocks_query::admitted_query_context::RequestContext,
    novarocks_query::api::CommandContext,
    novarocks_query::api::CommandError,
    novarocks_query::cancellation::QueryCancellationReason,
    novarocks_query::cancellation::QueryCancellationView,
    novarocks_query::command_result::RoutedExecutionError,
    novarocks_query::command_result::internal_error,
    novarocks_query::command_result::product_command_error,
    novarocks_query::command_result::routed_execution_service_error,
    novarocks_query::cpu::ElasticPublishRefusal,
    novarocks_query::protocol_delivery::QuerySessionOutput as StatementResult,
    novarocks_query::service::product_command::execute_product_command_edge,
    novarocks_query::session::QuerySession,
    novarocks_query::session::StatementSessionRequest,
    novarocks_query::session_control::SessionToken,
    novarocks_query::session_control::StatementToken,
    novarocks_query::session_error::QueryServiceError,
    novarocks_query::session_error::QueryServiceErrorKind,
    novarocks_query::session_outcome::cancellation_error,
    novarocks_query::sql::ProductSqlCommand,
    novarocks_query::sql::session::registry::SessionPropertyRegistry,
    novarocks_query_admission::ResourceGroup,
    novarocks_query_results::ResultWindowClass,
    novarocks_scalar_types::CompileControlError,
    novarocks_sql_parser::ast,
    std::{future::Future, time::Instant},
};
#[cfg(all(test, novarocks_dev_controls))]
mod catalog_action;
#[cfg(test)]
pub(crate) mod catalog_property_computation;
pub(crate) use novarocks_query::service::compiler;
#[cfg(test)]
use novarocks_query::service::routed_compiler_failure;

#[cfg(test)]
use novarocks_query::service::query_options_from_session_settings;
#[cfg(test)]
mod command_task;

#[cfg(test)]
use novarocks_query::service::command_worker::execute_synchronous_stage;
#[cfg(test)]
mod snapshot_wait;
#[cfg(test)]
mod table_operation_tests;

pub(crate) use novarocks_mv::actions::mv_action;
#[cfg(all(test, novarocks_dev_controls))]
mod mv_integration_tests;
#[cfg(test)]
pub(crate) use novarocks_mv::actions::mv_read_action;
#[cfg(test)]
pub(crate) mod session_property_computation;
#[cfg(test)]
pub(crate) mod statement_computation;

#[cfg(test)]
pub(crate) mod trino_statement;
#[cfg(test)]
pub(crate) use novarocks_table_write::actions::write_action;

#[cfg(test)]
use novarocks_query::command_result::routed_distributed_query_failure;
#[cfg(test)]
use novarocks_query::command_result::selected_execution_or_worker_fallback;
pub use novarocks_query::service::statement_session::CoordinatorQueryService;
#[cfg(test)]
use novarocks_query::service::statement_session::CoordinatorQuerySession;
#[cfg(test)]
use novarocks_table_maintenance::execution::command::maintenance_command_error;
#[cfg(test)]
use novarocks_table_write::actions::dml_result;
/// Builds the role-local product adapters at Coordinator role composition.
///
/// Query Application owns the closed command router and selects a consumer
/// after semantic lowering. This factory stays at the outer role boundary so
/// the query session receives an already-composed router rather than choosing
/// or constructing product adapters itself.
pub(crate) fn product_command_router(
    catalog: CatalogCommandExecutor,
    view: ViewCommandExecutor,
    iceberg_ref: IcebergRefCommandExecutor,
    statistics: StatisticsCommandExecutor,
    executor: DispatchExecutor,
    connector_io: novarocks_query::blocking_io::ConnectorBlockingIoSupervisor,
    policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
) -> ProductCommandRouter {
    ProductCommandRouter::new(
        Arc::new(novarocks_catalog::commands::CatalogCommands {
            policy,
            catalog,
            view,
            iceberg_ref,
            executor,
            connector_io,
        }),
        Arc::new(statistics),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_query::api::ExecutionFailurePresentation;

    #[test]
    fn runtime_task_refusal_survives_distributed_dml_and_final_user_projection() {
        use novarocks_failure_types::FailureProjection;
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let query = novarocks_execution_types::QueryExecutionId::new(
            novarocks_execution_types::QueryId::new(31, 32),
            novarocks_execution_types::AttemptId::new(1).unwrap(),
        )
        .unwrap();
        let identity = novarocks_execution_types::TaskIdentity::new(
            query,
            novarocks_execution_types::StageId::new(1).unwrap(),
            novarocks_execution_types::TaskId::new(1).unwrap(),
            backend,
        );
        for original in [
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                "FULL OUTER hash join".into(),
            ),
            novarocks_plan_codec::PhysicalEncodeError::Invalid("FULL OUTER hash join".into()),
        ] {
            let fact = original.failure_fact();
            let selected = novarocks_coordination_types::SelectedTaskTermination::new(
                identity,
                novarocks_execution_types::TerminationDetail::Failed(
                    novarocks_execution_types::TaskFailure::new_in_phase(
                        fact,
                        novarocks_execution_types::SafeDetail::truncating("FULL OUTER hash join"),
                        novarocks_execution_types::TaskFailurePhase::Preparation,
                    ),
                ),
            );
            let input =
                novarocks_query::execution_error::ExecutionFailureInput::from_selected_task(
                    &selected,
                )
                .unwrap();
            let error =
                novarocks_query::preparation::contract::DistributedQueryError::from_execution(
                    input.clone(),
                );
            let failure = novarocks_table_write::dml::error::DmlExecutionError::from(error)
                .into_dml_error(None);
            let service =
                routed_execution_service_error(dml_result::<()>(Err(failure)).unwrap_err());
            assert_eq!(service.execution_failure(), Some(&input));
            assert_eq!(service.user_error(), Some(&input.user_error()));
        }
    }

    #[test]
    fn compiled_dml_refusal_preserves_publication_terminal_at_the_client_boundary() {
        use novarocks_connector_types::{
            LakePublicationDisposition, LakePublicationFamily, LakePublicationTarget,
        };
        use novarocks_failure_types::FailureProjection;
        let target =
            LakePublicationTarget::try_new("ice".into(), "db".into(), Some("orders".into()), None)
                .unwrap();
        let mut attempt = novarocks_table_write::dml::attempt::DmlPublicationAttempt::new(
            novarocks_connector_types::testkit::lake_publication_id(),
            LakePublicationFamily::DataMutation,
            target,
            None,
        );
        attempt.terminal_known_uncommitted().unwrap();
        let terminal = attempt.terminal().unwrap().clone();
        for original in [
            novarocks_plan_codec::PhysicalEncodeError::Invalid("post-begin staging failed".into()),
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                "post-begin staging failed".into(),
            ),
        ] {
            let expected = original.failure_fact();
            let failure =
                novarocks_table_write::dml::error::DmlExecutionError::from_encode(original)
                    .into_dml_error(None)
                    .with_publication_terminal(terminal.clone());
            let service =
                routed_execution_service_error(dml_result::<()>(Err(failure)).unwrap_err());
            assert_eq!(service.execution_failure().unwrap().fact(), expected);
            assert_eq!(service.publication_terminal(), Some(&terminal));
            assert_eq!(
                service.publication_terminal().unwrap().disposition(),
                LakePublicationDisposition::KnownUncommitted
            );
        }
    }

    #[test]
    fn compiled_dml_refusal_survives_outer_executor_message_wrapping() {
        use novarocks_failure_types::FailureProjection;
        let original = novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
            "change-stream router".into(),
        );
        let expected = original.failure_fact();
        let failure = novarocks_table_write::dml::error::DmlExecutionError::from_encode(original)
            .into_dml_error(None);
        let service = routed_execution_service_error(dml_result::<()>(Err(failure)).unwrap_err());
        assert_eq!(service.execution_failure().unwrap().fact(), expected);
        let Some(novarocks_scalar_types::CompileControlError::Source(source)) =
            service.compile_control_error()
        else {
            panic!("retain the original encode source")
        };
        assert!(
            matches!(source.downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>(), Some(novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(detail)) if detail == "change-stream router")
        );
    }

    use std::{sync::Mutex, time::Duration};

    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_query::cancellation::QueryCancellationSource;

    #[test]
    fn coordinator_projects_query_application_session_settings_to_options() {
        let registry = SessionPropertyRegistry::new().unwrap();
        let mut state = registry.new_session_sql_state();
        state
            .apply_session_property_text(&registry, "task_concurrency", "4")
            .unwrap();
        let mut settings = state.execution_settings().clone();
        assert_eq!(
            query_options_from_session_settings(&settings).query_memory_limit_per_node_bytes,
            None
        );
        let defaults = query_options_from_session_settings(&settings);
        let wire = novarocks_coordinator_rpc::query_options::encode_query_options(&defaults);
        assert_eq!(wire.runtime_filter_scan_wait_time_ms, None);
        assert_eq!(wire.runtime_filter_wait_timeout_ms, None);
        settings.set_query_mem_limit_bytes(23).unwrap();
        settings.set_query_max_run_time(Duration::from_secs(17));
        settings
            .set_runtime_filter_scan_wait_time_ms(0)
            .expect("zero is valid");
        settings
            .set_runtime_filter_wait_timeout_ms(3)
            .expect("positive timeout is valid");
        for (read, fill) in [(true, true), (true, false), (false, true), (false, false)] {
            let mut permissions = settings.clone();
            permissions.set_enable_scan_datacache(read);
            permissions.set_enable_populate_datacache(fill);
            let options = query_options_from_session_settings(&permissions);
            assert_eq!(options.cache.enable_scan_datacache, read);
            assert_eq!(options.cache.enable_populate_datacache, fill);
        }

        let options = query_options_from_session_settings(&settings);
        let proto = novarocks_coordinator_rpc::query_options::encode_query_options(&options);

        assert_eq!(proto.query_max_run_time_ms, Some(17_000));
        assert_eq!(proto.query_memory_limit_per_node_bytes, Some(23));
        assert_eq!(proto.task_concurrency, Some(4));
        assert_eq!(proto.runtime_filter_scan_wait_time_ms, Some(0));
        assert_eq!(proto.runtime_filter_wait_timeout_ms, Some(3));
        assert!(proto.enable_scan_datacache);
        assert!(proto.enable_populate_datacache);
    }

    #[test]
    fn mv_write_preserves_session_node_limit() {
        use novarocks_coordinator_rpc::query_options::encode_query_options;
        use novarocks_query::preparation::contract::ResolvedQueryOptions;

        for expected in [None, Some(7), Some(0), Some(i64::MAX)] {
            let frozen = novarocks_mv::actions::mv_write_query_options(expected);
            let prepared = ResolvedQueryOptions::from_upstream(Some(frozen.clone()));
            assert_eq!(frozen.query_memory_limit_per_node_bytes, expected);
            for _ in 0..2 {
                let wire = encode_query_options(prepared.runtime_options());
                assert_eq!(wire.query_memory_limit_per_node_bytes, expected);
            }
        }
    }

    pub(super) fn ready_statement_topology() -> WorkerTopologyService {
        novarocks_query::statement_workers::testkit::TestWorkerTopology::new(1)
    }

    #[test]
    fn prepared_distributed_failure_route_keeps_selected_task_and_root_input() {
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_execution_types::{SafeDetail, TaskFailurePhase, TaskIdentity};
        use novarocks_execution_types::{StageId, TaskId};
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::execution_error::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };
        use novarocks_query::preparation::contract::DistributedQueryError;

        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(91, 8), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(2).unwrap(),
            TaskId::new(3).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let task_input = ExecutionFailureInput::new(
            ConnectorError::new(ConnectorErrorKind::Internal, "private selected Task cause")
                .failure_fact(),
            SafeDetail::new("backend operation failed").unwrap(),
            ExecutionFailureSite::Task {
                identity,
                phase: TaskFailurePhase::Execution,
            },
        );
        let root_input = ExecutionFailureInput::new(
            QueryFailureReason::DeadlineExceeded.failure_fact(),
            SafeDetail::new("root read reached its original deadline").unwrap(),
            ExecutionFailureSite::RootRead { root: identity },
        );
        for (error, expected) in [
            (
                DistributedQueryError::from_execution(task_input.clone()),
                task_input,
            ),
            (
                DistributedQueryError::from_execution(root_input.clone()),
                root_input,
            ),
        ] {
            // Exercise the existing typed carrier's service projection and
            // caller fallback, without driving an attempt.
            let routed = routed_distributed_query_failure(error);
            let service = selected_execution_or_worker_fallback(
                Err(routed),
                cancellation_error(QueryCancellationReason::ExplicitKill {
                    requester_session: novarocks_query::session_control::ClientSessionKey::new(7)
                        .expect("nonzero fixture requester"),
                }),
            );
            assert_eq!(service.execution_failure(), Some(&expected));
            assert_eq!(service.user_error(), Some(&expected.user_error()));
            assert!(!service.message().contains("private"));
            assert!(service.compile_control_error().is_none());
        }
    }

    #[test]
    fn prepared_distributed_failure_route_uses_original_domain_and_control_projection() {
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_failure_types::{FailureProjection, SharedFailureCause};
        use novarocks_query::execution_error::{ExecutionFailureSite, QueryFailureReason};
        use novarocks_query::preparation::contract::{
            DistributedQueryError, DistributedQueryErrorKind,
        };
        use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;

        let source =
            ConnectorError::new(ConnectorErrorKind::Unavailable, "private connector cause");
        let expected = source.failure_fact();
        let service = routed_execution_service_error(routed_distributed_query_failure(
            DistributedQueryError::from_source(
                DistributedQueryErrorKind::Failed,
                SharedFailureCause::new(source),
            ),
        ));
        let input = service.execution_failure().unwrap();
        assert_eq!(input.fact(), expected);
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        assert!(!service.message().contains("private"));

        let raw = LayoutResourceError::SourceModel;
        let control = CompileControlError::from_domain(raw);
        let service = routed_execution_service_error(routed_distributed_query_failure(
            DistributedQueryError::from_encode(novarocks_plan_codec::PhysicalEncodeError::Control(
                control.clone(),
            )),
        ));
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            control.failure_fact()
        );
        assert_eq!(
            service.execution_failure().unwrap().site(),
            ExecutionFailureSite::Coordinator
        );
        assert_eq!(service.compile_control_error(), Some(control));
        let Some(CompileControlError::Source(source)) = service.compile_control_error() else {
            panic!("the original control source must survive the routed boundary")
        };
        assert_eq!(source.downcast_ref::<LayoutResourceError>(), Some(&raw));

        let service = routed_execution_service_error(routed_distributed_query_failure(
            DistributedQueryError::new(DistributedQueryErrorKind::Failed, "private legacy detail"),
        ));
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            QueryFailureReason::PreparationFailed.failure_fact(),
        );
        assert!(!service.message().contains("private"));
    }

    #[test]
    fn caller_cancellation_keeps_publication_verdict_without_replacing_selected_input() {
        use novarocks_connector_types::{
            LakePublicationDisposition, LakePublicationFamily, LakePublicationMarkerHeader,
            LakePublicationNextAction, LakePublicationTarget, LakePublicationTerminal,
        };
        use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;

        let control = CompileControlError::from_domain(LayoutResourceError::SourceModel);
        for reason in [
            QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 },
            QueryCancellationReason::ExplicitKill {
                requester_session: novarocks_query::session_control::ClientSessionKey::new(7)
                    .expect("nonzero fixture requester"),
            },
        ] {
            for disposition in [
                LakePublicationDisposition::KnownUncommitted,
                LakePublicationDisposition::CommitUnknown,
                LakePublicationDisposition::KnownCommitted,
            ] {
                let terminal = LakePublicationTerminal::new(
                    LakePublicationMarkerHeader::new(
                        novarocks_connector_types::testkit::lake_publication_id(),
                        LakePublicationFamily::Write,
                    ),
                    LakePublicationTarget::try_new(
                        "private-catalog".into(),
                        "private-namespace".into(),
                        Some("private-table".into()),
                        None,
                    )
                    .unwrap(),
                    disposition,
                    if disposition.do_not_retry() {
                        LakePublicationNextAction::InspectPublishedState
                    } else {
                        LakePublicationNextAction::RetryStatement
                    },
                    None,
                );
                let expected = cancellation_error(reason.clone());
                let service = selected_execution_or_worker_fallback(
                    Err(RoutedExecutionError::Publication {
                        message: "private connector diagnostic must not become the cause".into(),
                        terminal: terminal.clone(),
                        compile_control: Some(control.clone()),
                    }),
                    cancellation_error(reason.clone()),
                );
                assert_eq!(service.execution_failure(), expected.execution_failure());
                assert_eq!(service.user_error(), expected.user_error());
                assert_eq!(service.publication_terminal(), Some(&terminal));
                assert_eq!(service.compile_control_error(), Some(control.clone()));
                assert_eq!(
                    service
                        .message()
                        .contains("do_not_retry=true; do not retry statement"),
                    disposition.do_not_retry(),
                );
                assert!(!service.message().contains("private"));
            }
            let service = selected_execution_or_worker_fallback(
                Err(RoutedExecutionError::Control(control.clone())),
                cancellation_error(reason.clone()),
            );
            assert_eq!(
                service.execution_failure(),
                cancellation_error(reason).execution_failure()
            );
            assert_eq!(service.compile_control_error(), Some(control.clone()));
        }
    }

    #[test]
    fn selected_task_execution_survives_dml_publication_and_sql_descriptor() {
        use novarocks_connector_types::{
            ConnectorError, ConnectorErrorKind, LakePublicationFamily, LakePublicationTarget,
        };
        use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
        use novarocks_execution_types::{SafeDetail, TaskFailurePhase, identity::TaskIdentity};
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(91, 7), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(2).unwrap(),
            TaskId::new(3).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let source =
            ConnectorError::new(ConnectorErrorKind::Internal, "private connector diagnostic");
        let input = ExecutionFailureInput::new(
            source.failure_fact(),
            SafeDetail::new("Unexpected failure (reason 4:10)").unwrap(),
            ExecutionFailureSite::Task {
                identity,
                phase: TaskFailurePhase::Execution,
            },
        );
        let target = LakePublicationTarget::try_new(
            "catalog".into(),
            "namespace".into(),
            Some("table".into()),
            None,
        )
        .unwrap();
        let mut attempt = novarocks_table_write::dml::attempt::DmlPublicationAttempt::new(
            novarocks_connector_types::testkit::lake_publication_id(),
            LakePublicationFamily::Write,
            target,
            None,
        );
        attempt.terminal_initial_uncommitted().unwrap();
        let terminal = attempt.terminal().unwrap().clone();
        let control = novarocks_scalar_types::CompileControlError::ResourceExhausted;
        let error = novarocks_table_write::dml::error::DmlExecutionError::from_distributed(
            novarocks_query::preparation::contract::DistributedQueryError::from_execution(
                input.clone(),
            ),
        )
        .into_dml_error(None)
        .with_publication_terminal(terminal.clone())
        .with_compile_control(Some(control.clone()));
        let routed = dml_result::<()>(Err(error)).unwrap_err();
        let service = routed_execution_service_error(routed);
        assert_eq!(service.execution_failure(), Some(&input));
        assert_eq!(service.publication_terminal(), Some(&terminal));
        assert_eq!(service.compile_control_error(), Some(control));
        let descriptor_message = "[query.execution.unexpected] Unexpected failure (reason 4:10)";
        assert_eq!(service.user_error(), Some(&input.user_error()));
        assert_eq!(
            service.user_error().unwrap().to_string(),
            descriptor_message
        );
        assert_eq!(
            service.message(),
            format!(
                "{descriptor_message} (lake publication id={} family=write disposition=KnownUncommitted)",
                terminal.header().publication_id(),
            ),
        );
        assert!(!terminal.do_not_retry());
        assert!(!service.message().contains("do_not_retry"));
        assert!(service.external_effect_disposition().is_none());
        assert!(!service.message().contains("private"));
        assert!(!service.message().contains("Executor:"));
        let delayed = selected_execution_or_worker_fallback(
            Err(RoutedExecutionError::Execution {
                input: Box::new(input.clone()),
                terminal: Some(terminal.clone()),
                compile_control: None,
                external_effect_disposition: None,
            }),
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 }),
        );
        assert_eq!(delayed.execution_failure(), Some(&input));
        assert_eq!(delayed.publication_terminal(), Some(&terminal));
        assert_eq!(delayed.message(), service.message());
        let legacy = selected_execution_or_worker_fallback(
            Err(RoutedExecutionError::Engine("legacy worker stopped".into())),
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 }),
        );
        let fallback =
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 });
        assert_eq!(legacy.execution_failure(), fallback.execution_failure());
        assert!(legacy.execution_failure().is_some());
        assert_eq!(legacy.kind(), QueryServiceErrorKind::Timeout);
        assert_eq!(legacy.message(), fallback.message());
    }

    #[test]
    fn original_control_failure_preserves_publication_verdict_and_is_not_cancellation() {
        use novarocks_connector_types::{LakePublicationFamily, LakePublicationTarget};
        use novarocks_failure_types::FailureProjection;
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        let target = LakePublicationTarget::try_new(
            "catalog".into(),
            "namespace".into(),
            Some("table".into()),
            None,
        )
        .unwrap();
        let mut attempt = novarocks_table_write::dml::attempt::DmlPublicationAttempt::new(
            novarocks_connector_types::testkit::lake_publication_id(),
            LakePublicationFamily::DataMutation,
            target,
            None,
        );
        attempt.terminal_initial_uncommitted().unwrap();
        let terminal = attempt.terminal().unwrap().clone();
        for raw in [
            LayoutResourceError::SourceModel,
            LayoutResourceError::Arithmetic,
        ] {
            let expected = raw.failure_fact();
            let cause = CompileControlError::from_domain(raw);
            let error = novarocks_table_write::dml::error::DmlError::compile_control(cause.clone())
                .with_publication_terminal(terminal.clone());
            let result = dml_result::<()>(Err(error));
            let Err(RoutedExecutionError::Execution {
                input,
                terminal: actual,
                compile_control,
                external_effect_disposition,
            }) = result
            else {
                panic!("the originating input, publication and rich source must survive")
            };
            assert_eq!(input.fact(), expected);
            assert_eq!(
                input.site(),
                novarocks_query::execution_error::ExecutionFailureSite::Coordinator
            );
            assert_eq!(actual, Some(terminal.clone()));
            assert_eq!(compile_control, Some(cause.clone()));
            let service = routed_execution_service_error(RoutedExecutionError::Execution {
                input: input.clone(),
                terminal: actual,
                compile_control,
                external_effect_disposition,
            });
            assert_eq!(service.execution_failure(), Some(input.as_ref()));
            assert_eq!(service.user_error(), Some(&input.user_error()));
            assert_ne!(service.kind(), QueryServiceErrorKind::Interrupted);
            assert_ne!(service.kind(), QueryServiceErrorKind::Timeout);
            assert_eq!(service.publication_terminal(), Some(&terminal));
            assert_eq!(service.compile_control_error(), Some(cause.clone()));
            assert_eq!(
                service.compile_control_error().unwrap().failure_fact(),
                expected
            );
            let service = routed_execution_service_error(routed_compiler_failure(
                CoordinatorQueryCompilerError::Control(cause.clone()),
                "SELECT value",
            ));
            assert_eq!(service.compile_control_error(), Some(cause));
        }
    }

    fn test_governed_cancellation() -> (
        novarocks_query::cancellation::deadlines::StatementService,
        novarocks_query::test_support::AdmittedQuery,
        QueryCancellationView,
    ) {
        let workload = novarocks_query::cancellation::deadlines::StatementService::new(
            novarocks_query_admission::AdmissionConfig::default(),
            std::task::Waker::wake,
        )
        .expect("test workload");
        workload.admission.open();
        let root = workload.test_query();
        let cancellation =
            QueryCancellationView::governed(root.statement.clone().cancellation(), None);
        (workload, root, cancellation)
    }

    #[tokio::test]
    async fn drop_view_runs_the_original_synchronous_ddl_on_the_dispatcher() {
        use novarocks_query::cpu::DispatchExecutorOwner;
        use novarocks_query::session_control::ClientSessionKey;
        use novarocks_query::view::{QueryViewService, ViewCommand};

        let (_workload, root, cancellation) = test_governed_cancellation();
        let mut dispatcher = DispatchExecutorOwner::new();
        let request = RequestContext::admit(RequestAdmission::new(
            None,
            "default".to_owned(),
            ClusterRole::Coordinator,
            novarocks_query::statement_workers::testkit::statement_workers(0),
            None,
            cancellation.clone(),
            novarocks_sql::compiler::SessionOptimizerSettings::default(),
            crate::connector::test_statement_settings(),
            None,
        ));
        let command = CommandContext::new(
            root.statement.clone(),
            novarocks_query::preparation::request::statement_request_context(
                cancellation,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
            StatementToken::new(SessionToken::new(ClientSessionKey::new(71).unwrap()), 1),
            "dispatcher-ddl-test",
        );
        let sealed = crate::fixtures::functions::identity_only();
        let view = ViewCommandExecutor::new(
            Arc::new(QueryViewService::new()),
            Arc::new(novarocks_catalog::view::CatalogViewEngine::new(
                Arc::new(sealed.metadata().clone()),
                Arc::new(novarocks_catalog::ConnectorControlHost::new()),
                crate::application::test_constant_policy(),
                sealed,
            )),
        );
        let source = "DROP VIEW IF EXISTS dispatch_test";
        let ast::TrinoStatement::DropView(node) =
            novarocks_query::sql::parse_single_statement(source).unwrap()
        else {
            panic!("expected Trino DROP VIEW statement")
        };
        let result = execute_product_command_edge(
            dispatcher.executor(),
            request,
            command,
            move |request, command| {
                assert!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("dispatcher-query-")
                );
                view.execute_command(
                    ViewCommand::Drop {
                        source,
                        node: &node,
                    },
                    request.session().current_catalog(),
                    request.session().current_database(),
                    command.connector_context(),
                    request,
                )
                .map(|result| match result {
                    novarocks_query::view::command::ViewExecution::Complete(output) => *output,
                    _ => panic!("DROP VIEW cannot create a declaration"),
                })
            },
        )
        .await
        .unwrap();
        assert!(matches!(result, StatementResult::Ok));
        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        root.statement.settle();
    }

    #[cfg(novarocks_dev_controls)]
    #[tokio::test]
    async fn synchronous_dispatch_refusal_returns_original_statement_owner_and_typed_cause() {
        use novarocks_coordination_types::{ExecutorKind, QueryFailureReason};
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::cpu::{DispatchExecutorOwner, WorkerClaimError};
        use std::error::Error;

        let (_workload, root, cancellation) = test_governed_cancellation();
        let original_scope = root.statement.clone();
        let mut dispatcher = DispatchExecutorOwner::new();
        let executor = dispatcher.executor();
        executor
            .submitter()
            .fail_next_thread_spawn_for_test(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "dispatcher test thread unavailable",
            ));
        let (result, owner, _) = execute_synchronous_stage(
            executor.clone(),
            cancellation.clone(),
            root.statement,
            None,
            None,
            || -> Result<(), _> { panic!("a refused command must never execute") },
        )
        .await
        .unwrap();
        let service = routed_execution_service_error(result.unwrap_err());
        let cause = service
            .failure_cause()
            .expect("retained executor submission failure");
        let submission = cause.downcast_ref::<ElasticPublishRefusal>().unwrap();
        assert!(matches!(
            submission,
            ElasticPublishRefusal::Claim(WorkerClaimError::Spawn {
                executor: ExecutorKind::Dispatcher,
                ..
            })
        ));
        let source = submission.source().unwrap().source().unwrap();
        assert_eq!(
            source.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            QueryFailureReason::ExecutorThreadSpawnFailed.failure_fact(),
        );
        assert_eq!(
            service.execution_failure().unwrap().error_kind(),
            novarocks_query::api::QueryExecutionErrorKind::Rejected,
        );
        assert!(owner.same_statement(&original_scope));
        assert!(cancellation.reason().is_none());

        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        let (result, owner, _) = execute_synchronous_stage(
            executor,
            cancellation.clone(),
            owner,
            None,
            None,
            || -> Result<(), _> { panic!("a closed dispatcher must never execute") },
        )
        .await
        .unwrap();
        let closed = routed_execution_service_error(result.unwrap_err());
        assert_eq!(
            closed.execution_failure().unwrap().fact(),
            QueryFailureReason::DispatchExecutorClosed.failure_fact(),
        );
        assert!(owner.same_statement(&original_scope));
        assert!(cancellation.reason().is_none());
        drop(owner);
    }

    #[tokio::test]
    async fn synchronous_dispatch_preserves_business_failure_and_original_worker_panic() {
        use novarocks_coordination_types::QueryFailureReason;
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::cpu::{DispatchExecutorOwner, ExecutorJobFailure};

        let (_workload, root, cancellation) = test_governed_cancellation();
        let mut dispatcher = DispatchExecutorOwner::new();
        let executor = dispatcher.executor();
        let (result, owner, _) = execute_synchronous_stage(
            executor.clone(),
            cancellation.clone(),
            root.statement,
            None,
            None,
            || {
                assert!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("dispatcher-query-")
                );
                Err::<(), _>(RoutedExecutionError::Engine(
                    "original command error".into(),
                ))
            },
        )
        .await
        .unwrap();
        assert_eq!(
            routed_execution_service_error(result.unwrap_err()).message(),
            "original command error"
        );

        let Err(failure) = execute_synchronous_stage(
            executor,
            cancellation,
            owner,
            None,
            None,
            || -> Result<(), _> { std::panic::panic_any(917_u32) },
        )
        .await
        else {
            panic!("worker panic must arrive as the original execution failure")
        };
        assert_eq!(
            failure.execution_failure().unwrap().fact(),
            QueryFailureReason::ExecutorWorkerPanicked.failure_fact(),
        );
        assert!(
            failure
                .failure_cause()
                .unwrap()
                .downcast_ref::<ExecutorJobFailure>()
                .unwrap()
                .original_payload_is::<u32>()
        );
        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
    }

    async fn assert_abandoned_synchronous_window() {
        use novarocks_query::cancellation::deadlines::StatementService;
        use novarocks_query::cpu::DispatchExecutorOwner;
        use novarocks_query_admission::AdmissionConfig;

        let workload =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        let capacity = workload.results.clone();
        workload.admission.open();
        let (root, window) = workload.test_window(ResultWindowClass::Local);
        let owner = root.statement;
        let cancellation = QueryCancellationView::governed(owner.clone().cancellation(), None);
        let mut dispatcher = DispatchExecutorOwner::new();
        let executor = dispatcher.executor();
        let alias = window.retain_alias();
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let worker_gate = Arc::clone(&gate);
        let (started, running) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            let produce = move || {
                started.send(()).unwrap();
                let (open, changed) = &*worker_gate;
                let (open, _) = changed
                    .wait_timeout_while(open.lock().unwrap(), Duration::from_secs(5), |open| !*open)
                    .unwrap();
                assert!(*open, "test worker gate timed out");
                Ok(StatementResult::Ok)
            };
            execute_synchronous_stage(executor, cancellation, owner, Some(alias), None, produce)
                .await
                .map(|(result, owner, _window)| (result, owner))
        });
        tokio::time::timeout(Duration::from_secs(2), running)
            .await
            .unwrap()
            .unwrap();

        drop(window);
        caller.abort();
        assert!(matches!(caller.await, Err(error) if error.is_cancelled()));
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        let (open, changed) = &*gate;
        *open.lock().unwrap() = true;
        changed.notify_all();
        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn abandoned_synchronous_command_retains_its_window_until_actual_worker_exit() {
        assert_abandoned_synchronous_window().await;
    }

    async fn assert_cancelled_cpu_window_until_worker_exit(class: ResultWindowClass) {
        use novarocks_query::cancellation::deadlines::StatementService;
        use novarocks_query::cpu::DispatchExecutorOwner;
        use novarocks_query_admission::AdmissionConfig;

        let workload =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        let capacity = workload.results.clone();
        workload.admission.open();
        let (root, window) = workload.test_window(class);
        let source = QueryCancellationSource::new();
        let cancellation = source.view();
        let mut dispatcher = DispatchExecutorOwner::new();
        let executor = dispatcher.executor();
        let alias = window.retain_alias();
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let worker_gate = Arc::clone(&gate);
        let (started, running) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            executor
                .submitter()
                .run_cancellable_job(cancellation, move || {
                    started.send(()).unwrap();
                    let (open, changed) = &*worker_gate;
                    let (open, _) = changed
                        .wait_timeout_while(open.lock().unwrap(), Duration::from_secs(5), |open| {
                            !*open
                        })
                        .unwrap();
                    assert!(*open, "test compiler gate timed out");
                    (StatementResult::Ok, Some(alias))
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), running)
            .await
            .unwrap()
            .unwrap();
        source.request(QueryCancellationReason::ClientDisconnected);
        assert!(matches!(
            caller.await.unwrap(),
            Err(novarocks_query::cpu::ExecutorRunError::Cancelled(
                QueryCancellationReason::ClientDisconnected
            ))
        ));

        root.statement.settle();
        drop(window);
        let expected = match class {
            ResultWindowClass::Client => [1, 0, 0, 0],
            ResultWindowClass::Local => [0, 1, 0, 0],
            ResultWindowClass::Internal => [0, 0, 1, 0],
            ResultWindowClass::Closing => unreachable!("preparation cannot enter Closing"),
        };
        assert_eq!(capacity.snapshot().held_positions, expected);
        let (open, changed) = &*gate;
        *open.lock().unwrap() = true;
        changed.notify_all();
        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn cancelled_cpu_work_keeps_internal_window_until_worker_exit() {
        assert_cancelled_cpu_window_until_worker_exit(ResultWindowClass::Internal).await;
    }

    #[tokio::test]
    async fn cancelled_cpu_work_keeps_client_window_until_worker_exit() {
        assert_cancelled_cpu_window_until_worker_exit(ResultWindowClass::Client).await;
    }

    #[tokio::test]
    async fn cancelled_cpu_work_keeps_local_window_until_worker_exit() {
        assert_cancelled_cpu_window_until_worker_exit(ResultWindowClass::Local).await;
    }

    #[test]
    fn cancellation_errors_keep_timeout_distinct_from_interrupts() {
        assert_eq!(
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 25 }).kind(),
            QueryServiceErrorKind::Timeout
        );
        assert_eq!(
            cancellation_error(QueryCancellationReason::ClientDisconnected).kind(),
            QueryServiceErrorKind::Interrupted
        );
        assert_eq!(
            cancellation_error(QueryCancellationReason::ExplicitKillConnection {
                requester_session: novarocks_query::session_control::ClientSessionKey::new(8)
                    .expect("nonzero fixture requester")
            })
            .kind(),
            QueryServiceErrorKind::Interrupted
        );
    }

    #[test]
    fn preparation_errors_keep_timeout_distinct_from_unavailability() {
        let cancellation = novarocks_query::cancellation::QueryCancellationSource::new().view();
        assert_eq!(
            QueryServiceError::new(QueryServiceErrorKind::Timeout, "deadline elapsed")
                .reconcile_local_stop_observation(&cancellation)
                .kind(),
            QueryServiceErrorKind::Timeout
        );
        assert_eq!(
            QueryServiceError::new(QueryServiceErrorKind::Unavailable, "topology unavailable")
                .reconcile_local_stop_observation(&cancellation)
                .kind(),
            QueryServiceErrorKind::Unavailable
        );
    }
}

#[cfg(test)]
mod maintenance_selected_failure_tests {
    use super::*;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{SafeDetail, TaskFailurePhase, TaskIdentity};
    use novarocks_failure_types::FailureProjection;
    use novarocks_query::api::ExecutionFailurePresentation;
    use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_table_maintenance::runtime::{MaintenanceJobState, TerminalError};

    fn selected_input() -> ExecutionFailureInput {
        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(91, 18), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(2).unwrap(),
            TaskId::new(3).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        ExecutionFailureInput::new(
            novarocks_local_compiler::FragmentCompileError::Unsupported {
                node: None,
                feature: "connector relation other than a table",
            }
            .failure_fact(),
            SafeDetail::new("local fragment capability admission failed").unwrap(),
            ExecutionFailureSite::Task {
                identity,
                phase: TaskFailurePhase::Preparation,
            },
        )
    }

    #[test]
    fn maintenance_selected_input_reaches_sql_without_text_reclassification() {
        let input = selected_input();
        let terminal = TerminalError::known_uncommitted("private backend diagnostic")
            .with_execution_failure(Some(input.clone()));
        let service = routed_execution_service_error(product_command_error(
            maintenance_command_error(terminal),
        ));
        assert_eq!(service.execution_failure(), Some(&input));
        assert_eq!(
            service.user_error().unwrap().code(),
            input.user_error().code()
        );
        assert!(service.message().starts_with("[UnsupportedCompiledShape]"));
        assert!(!service.message().contains("private backend diagnostic"));
        // The same text without the selected input is not evidence.
        let text = maintenance_command_error(TerminalError::known_uncommitted(
            input.user_error().to_string(),
        ));
        assert_eq!(text.execution_failure(), None);
    }

    #[test]
    fn maintenance_selected_input_and_publication_verdict_both_reach_sql() {
        use novarocks_query::api::StatementExternalEffectDisposition;
        for (state, disposition, label) in [
            (
                MaintenanceJobState::CommitUnknown,
                StatementExternalEffectDisposition::CommitUnknown,
                "CommitUnknown",
            ),
            (
                MaintenanceJobState::KnownCommittedFinalizationFailed,
                StatementExternalEffectDisposition::KnownCommitted,
                "KnownCommitted",
            ),
            (
                MaintenanceJobState::KnownUncommitted,
                StatementExternalEffectDisposition::KnownUncommitted,
                "KnownUncommitted",
            ),
        ] {
            let input = selected_input();
            let control = novarocks_scalar_types::CompileControlError::ResourceExhausted;
            let mut terminal = TerminalError::known_uncommitted("private publication detail")
                .with_execution_failure(Some(input.clone()))
                .with_compile_control(Some(control.clone()));
            terminal.state = state;
            let command = maintenance_command_error(terminal);
            assert_eq!(command.execution_failure(), Some(&input));
            assert_eq!(command.external_effect_disposition(), Some(disposition));
            let service = routed_execution_service_error(product_command_error(command));
            assert_eq!(service.execution_failure(), Some(&input));
            assert_eq!(service.compile_control_error(), Some(control));
            assert_eq!(service.external_effect_disposition(), Some(disposition));
            assert_eq!(service.publication_terminal(), None); // No invented identity/header.
            assert_eq!(
                service.user_error().unwrap().code(),
                input.user_error().code()
            );
            assert!(service.message().starts_with("[UnsupportedCompiledShape]"));
            assert!(!service.message().contains("private publication detail"));
            assert_eq!(
                service.message().contains("do not retry statement"),
                disposition.do_not_retry()
            );
            if disposition.do_not_retry() {
                assert!(service.message().contains(label));
            }
        }
        // An untyped message is still not evidence of an execution cause.
        let command = maintenance_command_error(TerminalError::commit_unknown(
            "original publication verdict",
        ));
        assert_eq!(command.execution_failure(), None);
        assert_eq!(
            command.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(command.to_string().contains("original publication verdict"));
        let service = routed_execution_service_error(product_command_error(command));
        assert_eq!(service.execution_failure(), None);
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(service.message().contains("original publication verdict"));
        assert!(service.message().contains("do not retry statement"));
    }
    #[test]
    fn maintenance_untyped_publication_survives_original_caller_control_fallback() {
        use novarocks_query::api::StatementExternalEffectDisposition;
        let command =
            maintenance_command_error(TerminalError::commit_unknown("original abort uncertainty"));
        let fallback =
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 });
        let expected = fallback.execution_failure().cloned();
        let service = selected_execution_or_worker_fallback(
            Err(product_command_error(command)),
            fallback.clone(),
        );
        assert_eq!(service.execution_failure(), expected.as_ref());
        assert_eq!(service.kind(), fallback.kind());
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(service.message().contains("do not retry statement"));
    }
}

#[cfg(test)]
mod maintenance_failure_cause_tests {
    use super::*;
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};

    #[test]
    fn neutral_command_effect_preserves_non_lake_cause_without_domain_terminal() {
        use novarocks_query::api::StatementExternalEffectDisposition;
        let cause = SharedFailureCause::new(
            novarocks_query::statement_error::StatementError::Capacity("original statement input"),
        );
        let fact = cause.failure_fact();
        for disposition in [
            StatementExternalEffectDisposition::KnownUncommitted,
            StatementExternalEffectDisposition::CommitUnknown,
            StatementExternalEffectDisposition::KnownCommitted,
        ] {
            for control in [
                None,
                Some(CompileControlError::Cancelled),
                Some(CompileControlError::DeadlineExceeded),
                Some(CompileControlError::ResourceExhausted),
            ] {
                let command = CommandError::from_failure_cause(cause.clone())
                    .with_compile_control(control.clone())
                    .with_external_effect_disposition(Some(disposition));
                let service = selected_execution_or_worker_fallback(
                    Err(product_command_error(command)),
                    internal_error("late observer failure"),
                );
                assert_eq!(service.failure_cause(), Some(&cause));
                assert_eq!(service.execution_failure().unwrap().fact(), fact);
                assert_eq!(service.external_effect_disposition(), Some(disposition));
                assert!(service.publication_terminal().is_none());
                assert_eq!(service.compile_control_error(), control);
                assert!(!service.message().contains("maintenance publication"));
                assert!(!service.message().contains("lake publication"));
                assert_eq!(
                    service.message().contains("do not retry statement"),
                    disposition.do_not_retry()
                );
            }
        }
    }

    #[test]
    fn optimizer_timeout_keeps_its_complete_text_on_every_statement_path() {
        use novarocks_mv::command::mv_application_command_error;
        use novarocks_mv::execution::refresh_preparation::async_facts::PreparationError;
        use novarocks_query::execution_error::optimizer_timeout_message;
        use novarocks_sql::compiler::SqlCompileError;
        use novarocks_table_write::dml::error::DmlExecutionError;

        let (cause, text) = crate::fixtures::facts::optimizer_timeout();
        let compile = || SqlCompileError::CompilationSource(cause.clone());
        let query =
            routed_compiler_failure(CoordinatorQueryCompilerError::from_compile(compile()), "");
        let dml = DmlExecutionError::from_compile(compile()).into_dml_error(None);
        let refresh = mv_application_command_error(PreparationError::from(compile()).0);
        for (path, routed) in [
            ("query", query),
            ("dml", dml_result::<()>(Err(dml)).unwrap_err()),
            ("refresh", product_command_error(refresh)),
        ] {
            let service = routed_execution_service_error(routed);
            assert_eq!(
                service.execution_failure().unwrap().fact(),
                cause.failure_fact(),
                "{path}"
            );
            assert_eq!(
                optimizer_timeout_message(&service).as_deref(),
                Some(text.as_str()),
                "{path}"
            );
        }
    }

    #[test]
    fn command_projection_and_late_fallback_keep_original_source_and_publication() {
        let mutation = novarocks_connector_api::connector::ConnectorMutationFailure::from_connector(
            novarocks_connector_types::ConnectorError::compile_interruption(
                CompileControlError::from_domain(novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic),
            ),
        );
        let cause = SharedFailureCause::new(mutation);
        let fact = cause.failure_fact();
        let original = novarocks_table_maintenance::runtime::TerminalError::commit_unknown(
            "publication unknown",
        )
        .with_failure_cause(Some(cause.clone()));
        let routed = product_command_error(maintenance_command_error(original));
        let service =
            selected_execution_or_worker_fallback(Err(routed), internal_error("late stop"));
        assert_eq!(service.failure_cause(), Some(&cause));
        assert_eq!(service.execution_failure().unwrap().fact(), fact);
        assert_eq!(
            service.external_effect_disposition(),
            Some(novarocks_query::api::StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(service.compile_control_error().is_none());
        assert_eq!(
            std::error::Error::source(&service)
                .unwrap()
                .downcast_ref::<SharedFailureCause>(),
            Some(&cause)
        );
    }
}

#[cfg(test)]
mod mv_guard_application_cause_tests {
    use super::*;
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};

    #[test]
    fn dml_guard_application_retains_original_qse_and_cause_through_late_stop() {
        let connector = novarocks_connector_types::ConnectorError::from_domain_static(
            novarocks_connector_types::ConnectorErrorKind::Interrupted,
            CompileControlError::ResourceExhausted,
            "original guarded DML connector refusal",
        );
        let cause = std::error::Error::source(&connector)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        let original = novarocks_mv::domain::application::connector_application_error(connector);
        let failure = novarocks_table_write::dml::error::DmlExecutionError::from(original.clone())
            .into_dml_error(None);
        let routed = dml_result::<()>(Err(failure));
        let service = selected_execution_or_worker_fallback(
            routed.map(|_| StatementResult::Ok),
            QueryServiceError::from_compile_control(CompileControlError::Cancelled),
        );
        assert_eq!(service, original);
        assert_eq!(service.failure_cause(), Some(&cause));
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            cause.failure_fact()
        );
    }

    #[test]
    fn dml_guard_plain_policy_message_stays_plain() {
        let original = novarocks_mv::domain::application::application_error(
            "table is a materialized view; use its MV command",
        );
        let failure = novarocks_table_write::dml::error::DmlExecutionError::from(original.clone())
            .into_dml_error(None);
        let service = routed_execution_service_error(dml_result::<()>(Err(failure)).unwrap_err());
        assert_eq!(service, original);
        assert!(service.failure_cause().is_none());
        assert!(service.execution_failure().is_none());
    }
}
#[cfg(test)]
mod product_user_error_projection_tests {
    use super::*;
    #[test]
    fn original_product_descriptor_keeps_its_code_and_independent_effect() {
        let novarocks_sql::compiler::SqlCompileError::Analyze(analyze) =
            novarocks_sql::compiler::SqlCompileError::from(
                novarocks_functions::FunctionBindingError::UnavailableImplementation(
                    novarocks_functions::FunctionOverloadId::try_new(
                        "fixture/product/missing-pure-v1",
                    )
                    .unwrap(),
                ),
            )
        else {
            panic!("the actual analyzer authors the descriptor")
        };
        let original = analyze.to_user_error(None);
        for effect in [
            None,
            Some(novarocks_query::api::StatementExternalEffectDisposition::KnownCommitted),
        ] {
            let command = CommandError::from_user_error(original.clone())
                .with_external_effect_disposition(effect);
            let selected = routed_execution_service_error(product_command_error(command));
            assert_eq!(selected.user_error(), Some(&original));
            assert_eq!(selected.external_effect_disposition(), effect);
            assert!(selected.compile_control_error().is_none());
        }
    }
}
