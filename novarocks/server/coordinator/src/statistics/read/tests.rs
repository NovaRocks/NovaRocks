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
// software distributed under the Apache License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! SQL statistics results preserve their typed fields and domain failures.
use super::*;
use novarocks_query::api::ExecutionFailurePresentation;
fn target(catalog: &str, namespace: &str) -> application::StatisticsTableTarget {
    application::StatisticsTableTarget {
        catalog: catalog.into(),
        namespace: namespace.into(),
        table: "orders".into(),
    }
}
#[test]
fn missing_table_has_a_sql_owned_identity_and_keeps_the_original_cause() {
    let error = target_error(
        ConnectorError::new(ConnectorErrorKind::NotFound, "raw missing table"),
        &target("ice", "db"),
    );
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.analyze.unknown_table"
    );
    assert_eq!(
        error
            .failure_cause()
            .unwrap()
            .downcast_ref::<ConnectorError>()
            .unwrap()
            .kind(),
        ConnectorErrorKind::NotFound
    );
    assert!(error.message().contains("ice.db.orders"));
}
#[test]
fn unsupported_relations_keep_their_typed_unsupported_fact() {
    for table in [
        target("system", "metadata"),
        target("ice", "information_schema"),
    ] {
        assert_eq!(
            reject_system_relation(&table).unwrap_err().kind(),
            ConnectorErrorKind::Unsupported
        );
    }
    assert!(reject_system_relation(&target("ice", "db")).is_ok());
    assert_eq!(
        connector_error(unsupported_relation("views"))
            .execution_failure()
            .unwrap()
            .descriptor()
            .descriptor
            .code
            .as_str(),
        "query.execution.unsupported"
    );
}

#[test]
fn connector_projection_keeps_the_original_typed_cause() {
    use novarocks_failure_types::FailureProjection;
    let original =
        ConnectorError::compile_interruption(novarocks_scalar_types::CompileControlError::Source(
            novarocks_failure_types::SharedFailureCause::new(WorkError::Capacity(
                "original read capacity",
            )),
        ));
    let service = connector_error(original.clone());
    assert_eq!(
        service.execution_failure().unwrap().fact(),
        original.failure_fact()
    );
    assert_eq!(
        service
            .failure_cause()
            .unwrap()
            .downcast_ref::<ConnectorError>(),
        Some(&original)
    );
}

fn io_profile() -> novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile {
    use std::num::{NonZeroU64, NonZeroUsize};
    novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile::try_new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroU64::new(
            crate::query_execution::maintenance::io_admission::fixtures::body_metadata_bytes(),
        )
        .unwrap(),
        NonZeroU64::new(128).unwrap(),
        vec![novarocks_resource_api::SharedDependency::LocalHost],
    )
    .unwrap()
}

#[test]
fn residual_withdraws_the_original_uninstalled_bootstrap_after_cancellation() {
    use crate::query_execution::maintenance::io_admission::fixtures::original_governor;
    let (control, root) = original_governor();
    let io = MetadataIoAdmission::new(
        root.owner.scope(),
        io_profile(),
        std::mem::size_of::<StatisticsReadAction>() as u64,
    )
    .unwrap();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    root.owner
        .cancel(novarocks_workload_control::CancellationReason::Requested);
    let mut ordinary = None;
    let mut closed = false;
    assert!(matches!(
        poll_read_io_retirement(&io, &mut ordinary, &mut closed, &mut cx),
        Poll::Ready(Ok(()))
    ));
    assert!(closed);
    assert!(matches!(io.root_capacity(), Err(WorkError::Released)));
    assert!(io.health_failure().is_none());
    drop(io);
    root.business.release();
    root.owner.complete_after_terminal_cancel_settled();
    control.close_admission();
    assert!(
        control.shutdown().is_ok(),
        "the original reply and bootstrap actually retired"
    );
}

#[test]
fn residual_keeps_ordinary_cancellation_separate_from_real_request_exit() {
    use crate::query_execution::maintenance::io_admission::fixtures::original_governor;
    use novarocks_connector_api::connector::ConnectorIoAdmissionPort;
    use novarocks_resource_api::SharedDependency;
    let (control, root) = original_governor();
    let io = MetadataIoAdmission::new(
        root.owner.scope(),
        io_profile(),
        std::mem::size_of::<StatisticsReadAction>() as u64,
    )
    .unwrap();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut ready = false;
    for _ in 0..256 {
        ready = io.poll_progress(&root.owner, &mut cx).unwrap();
        if ready {
            break;
        }
    }
    assert!(ready);
    let request = io.request(SharedDependency::LocalHost).unwrap();
    let mut permit = None;
    for _ in 0..256 {
        if matches!(
            request.poll_admitted_in(&mut permit, &mut cx),
            Poll::Ready(Ok(()))
        ) {
            break;
        }
        io.poll_continuing(&mut cx).unwrap();
    }
    assert!(
        permit.is_some(),
        "the exact request really obtained its grant"
    );
    // Cancellation alone is not an I/O refusal. Submit another real request,
    // then receive its original failed admission while the first grant lives.
    let refused_request = io.request(SharedDependency::LocalHost).unwrap();
    let mut refused_permit = None;
    assert!(
        refused_request
            .poll_admitted_in(&mut refused_permit, &mut cx)
            .is_pending()
    );
    root.owner
        .cancel(novarocks_workload_control::CancellationReason::Requested);
    let mut refusal = None;
    for _ in 0..256 {
        io.poll_continuing(&mut cx).unwrap();
        match refused_request.poll_admitted_in(&mut refused_permit, &mut cx) {
            Poll::Ready(Err(error)) => {
                refusal = Some(error);
                break;
            }
            Poll::Ready(Ok(())) => panic!("a cancelled pending request cannot obtain a grant"),
            Poll::Pending => {}
        }
    }
    assert_eq!(
        refusal
            .expect("receive the original admission refusal")
            .kind(),
        ConnectorErrorKind::Cancelled
    );
    assert!(refused_permit.is_none());
    let cancelled = WorkError::Cancelled(novarocks_workload_control::CancellationReason::Requested);
    assert_eq!(io.failure(), Some(cancelled.clone()));
    drop(refused_request);
    let mut ordinary = None;
    let mut closed = false;
    assert!(poll_read_io_retirement(&io, &mut ordinary, &mut closed, &mut cx).is_pending());
    assert!(
        ordinary.is_none(),
        "the residual has not received actual quiescence yet"
    );
    assert!(!closed);
    assert!(io.health_failure().is_none());
    drop(permit);
    assert!(
        poll_read_io_retirement(&io, &mut ordinary, &mut closed, &mut cx).is_pending(),
        "a live request alias is still an original obligation"
    );
    drop(request);
    let mut exited = false;
    for _ in 0..256 {
        match poll_read_io_retirement(&io, &mut ordinary, &mut closed, &mut cx) {
            Poll::Ready(Ok(())) => {
                exited = true;
                break;
            }
            Poll::Ready(Err(error)) => panic!("ordinary refusal became health: {error:?}"),
            Poll::Pending => {}
        }
    }
    assert!(exited && closed);
    assert_eq!(ordinary, Some(cancelled));
    assert!(io.health_failure().is_none());
    // After positive exit, idempotence must not reopen business progress and
    // reinterpret its retained cancellation or Released state as raw health.
    assert!(matches!(
        poll_read_io_retirement(&io, &mut ordinary, &mut closed, &mut cx),
        Poll::Ready(Ok(()))
    ));
    drop(io);
    root.business.release();
    root.owner.complete_after_terminal_cancel_settled();
    control.close_admission();
    assert!(control.shutdown().is_ok(), "same original WC really drains");
}

#[test]
fn policy_plan_uses_the_authorized_target_with_its_exact_identifier_parts() {
    use novarocks_sql::compiler::{SqlCompileControl, SqlLogicalExplainCatalog, SqlSessionContext};
    let mut table = target("ice", "select");
    table.table = "order".into();
    let logical = SqlLogicalExplainCatalog::try_new_for_input(
        planning::read_input(&table),
        SqlSessionContext {
            current_catalog: Some("other".into()),
            current_database: "public".into(),
            optimizer_settings: Default::default(),
            sql_semantics: Default::default(),
        },
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let [need] = logical.needs() else {
        panic!("only the original table is needed")
    };
    let identity = need.relation();
    assert_eq!(identity.catalog, "ice");
    assert_eq!(identity.namespace, "select");
    assert_eq!(identity.table, "order");
}

#[test]
fn invalid_policy_on_a_statistics_read_retains_its_sql_failure() {
    for mask in [false, true] {
        let error = novarocks_sql::analyze_error::AnalyzeError::invalid_policy(
            mask,
            "invalid expression on ice.db.orders",
            novarocks_sql_parser::SYNTHETIC,
        );
        let expected = error.to_user_error(None);
        let actual = planning::compile_error(error.into());
        assert_eq!(actual.user_error().unwrap().code(), expected.code());
    }
}
