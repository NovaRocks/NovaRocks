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

//! Check the original execution handoff and the cancellation cell at destruction.
use super::*;
use crate::query_control::QueryApplicationControl;
use crate::session_control::{QueryControlService, SessionIdentity};
use novarocks_workload_control::{
    CancellationReason, ResourceConfig, WorkloadConfig, WorkloadControl,
};
use std::sync::Arc;

#[tokio::test]
async fn explicit_client_cancel_preserves_sealed_success_and_specific_unsealed_cause() {
    for sealed in [false, true] {
        let application = Arc::new(QueryApplicationControl::default());
        let service = QueryControlService::new(application);
        let session = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                crate::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let workload = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024,
                control_bytes: 128,
                per_scope_bytes: 896,
            },
        )
        .unwrap();
        workload.mark_ready().unwrap();
        let mut statement = service
            .begin_queued_governed_query_statement(
                session.token(),
                &workload.root_admission(),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let owner = statement.take_execution_owner().unwrap();
        let scope = statement.scope().clone();
        // Keep the original read-only facts before settlement releases Work.
        let cancellation = scope.cancellation().unwrap();
        owner.complete();
        let mut protocol = GovernedProtocolOwner::new(statement);
        if sealed {
            assert_eq!(
                protocol.seal_success_visibility(),
                GovernedStatementVisibilitySealOutcome::Sealed
            );
        }
        let outcome = protocol.client_cancel_requested();
        assert_eq!(
            outcome,
            if sealed {
                GovernedStatementFinishOutcome::ProtocolFailed
            } else {
                GovernedStatementFinishOutcome::Cancelled(CancellationReason::ClientCancelRequested)
            }
        );
        assert_eq!(
            cancellation.reason(),
            if sealed {
                None
            } else {
                Some(CancellationReason::ClientCancelRequested)
            }
        );
        drop(cancellation);
        scope.wait_released().await;
        assert_eq!(workload.snapshot().admitted_queries, 0);
        assert_eq!(workload.snapshot().root_responsibilities, 0);
    }
}

#[tokio::test]
async fn real_output_handoff_guards_preserve_cancel_and_original_work_exit() {
    for already_transferred in [false, true] {
        let application = Arc::new(QueryApplicationControl::default());
        let service = QueryControlService::new(application);
        let session = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                crate::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let workload = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024,
                control_bytes: 128,
                per_scope_bytes: 896,
            },
        )
        .unwrap();
        workload.mark_ready().unwrap();
        let mut statement = service
            .begin_queued_governed_query_statement(
                session.token(),
                &workload.root_admission(),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let scope = statement.scope().clone();
        let owner = statement.take_execution_owner().unwrap();
        let mut execution = ExecutionOutputObligation::new(
            owner.cancellation_requester(),
            ExecutionOutput::Completion,
        );
        if already_transferred {
            assert!(matches!(
                execution.take_output(),
                Some(ExecutionOutput::Completion)
            ));
        }
        let error = match StreamingStatementResult::try_from_execution(execution, statement) {
            Err(error) => error,
            Ok(_) => panic!("Rows handoff cannot accept this output shape"),
        };
        let input = error
            .execution_failure()
            .expect("the guard supplies its own result contract fact");
        assert_eq!(
            input.fact(),
            QueryFailureReason::ResultProtocol.failure_fact()
        );
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        assert_eq!(
            input.user_error().phase(),
            novarocks_user_error::ErrorPhase::Execution
        );
        assert_eq!(input.user_error().location(), None);
        assert_eq!(
            error.message(),
            if already_transferred {
                "read execution output was already transferred"
            } else {
                "read execution returned completion-only output"
            }
        );
        assert_eq!(
            scope.cancellation().unwrap().reason(),
            Some(CancellationReason::Requested)
        );
        assert_eq!(workload.snapshot().root_responsibilities, 1);
        owner.complete();
        scope.wait_released().await;
        assert_eq!(workload.snapshot().root_responsibilities, 0);
    }
}

#[tokio::test]
async fn only_unfinished_stream_settlement_interrupts_the_original_execution() {
    use novarocks_coordination::delivery::{
        ResultDeliveryDisposition, ResultField, ResultRowCarrier, ResultSchema,
    };
    for mode in ["before split", "after split", "cancel", "success"] {
        let control = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
        let lease = control
            .register_session(SessionIdentity::client_statement(
                control.mint_client_query_id(),
                crate::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let workload = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        workload.mark_ready().unwrap();
        let mut statement = control
            .begin_queued_governed_query_statement(
                lease.token(),
                &workload.root_admission(),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let owner = statement.take_execution_owner().unwrap();
        let scope = owner.scope();
        let cancellation = scope.cancellation().unwrap();
        let (_transport, schema, _sender, stream) =
            novarocks_coordination::delivery::testing::channel(
                novarocks_execution_types::QueryId::new(17, 23),
                ResultSchema::new(Vec::<ResultField>::new()),
                ResultRowCarrier::relayed(novarocks_result_types::RootOutputKind::CountOnly, None)
                    .unwrap(),
                1,
            )
            .unwrap();
        let output = ExecutionOutputObligation::new(
            owner.cancellation_requester(),
            ExecutionOutput::Rows(stream),
        );
        let result = StreamingStatementResult::try_from_execution(output, statement).unwrap();
        if mode == "before split" {
            drop(result);
        } else {
            let (reader, mut settlement) = result.into_parts();
            drop(reader);
            assert_eq!(cancellation.reason(), None);
            assert_eq!(workload.snapshot().admitted_queries, 1);
            match mode {
                "cancel" => {
                    settlement.client_cancel_requested();
                }
                "success" => {
                    assert_eq!(
                        settlement.seal_success_visibility(),
                        GovernedStatementVisibilitySealOutcome::Sealed
                    );
                    settlement.complete();
                }
                _ => drop(settlement),
            }
        }
        assert_eq!(schema.await.unwrap(), ResultDeliveryDisposition::Dropped);
        assert_eq!(
            cancellation.reason(),
            match mode {
                "cancel" => Some(CancellationReason::ClientCancelRequested),
                "success" => None,
                _ => Some(CancellationReason::Requested),
            }
        );
        assert_eq!(workload.snapshot().admitted_queries, 0);
        owner.complete_after_terminal_cancel_settled();
        scope.wait_released().await;
    }
}
