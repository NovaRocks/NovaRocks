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

use crate::execution_error::ExecutionFailurePresentation;
use novarocks_coordination::{PlanSeal, delivery::*};
use novarocks_coordination_types::{AttemptActivationIdentity, QueryExecutionError};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_failure_types::FailureProjection;
use novarocks_logical_execution::{
    effect::ConsumerEffect, input::ConsumerFact, start::RootCarrier,
};
use novarocks_physical_plan::PlanVersionId;
use novarocks_result_types::RootOutputKind;
use std::{num::NonZeroUsize, sync::Arc};
fn activation(n: u64) -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(
        17,
        QueryExecutionId::new(QueryId::new(19, 23), AttemptId::new(n).unwrap()).unwrap(),
        n + 1,
    )
}
fn plan() -> PlanSeal {
    PlanSeal::Version(PlanVersionId::try_new([37; 16]).unwrap())
}
fn carrier() -> RootCarrier {
    RootCarrier {
        kind: RootOutputKind::CountOnly,
        client_rows: None,
    }
}

fn client() -> ConsumerExecutor {
    ConsumerExecutor::new_client(
        activation(1),
        ResultSchema::new(Vec::<ResultField>::new()),
        carrier(),
        plan(),
        NonZeroUsize::MIN,
        None,
    )
    .unwrap()
}
async fn exposed(owner: &ConsumerExecutor) -> QueryResultStream {
    assert!(matches!(
        owner
            .execute(ConsumerEffect::ExposeOutput {
                activation: activation(1)
            })
            .await,
        ConsumerFact::OutputExposed
    ));
    owner.take_exposed_output().unwrap()
}
#[tokio::test]
async fn ordinary_failure_reaches_only_the_exposed_client_rows_statement() {
    use crate::session_control::{QueryControlService, SessionIdentity};
    use novarocks_result_types::{ClientRowProfile, RootProfileV1};
    use novarocks_workload_control::{WorkloadConfig, WorkloadControl};
    for mode in ["count", "startup", "exposed"] {
        let control = QueryControlService::new(Arc::new(
            crate::query_control::QueryApplicationControl::default(),
        ));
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
        let statement = control
            .begin_queued_governed_query_statement(
                lease.token(),
                &workload.root_admission(),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let consumer = if mode == "count" {
            client()
        } else {
            ConsumerExecutor::new_client(
                activation(1),
                ResultSchema::new(Vec::<ResultField>::new()),
                RootCarrier {
                    kind: RootOutputKind::ClientRows,
                    client_rows: Some(
                        ClientRowProfile::try_new(
                            RootProfileV1::SEGMENT_BYTES,
                            RootProfileV1::ROW_PAYLOAD_BYTES,
                        )
                        .unwrap(),
                    ),
                },
                plan(),
                NonZeroUsize::MIN,
                None,
            )
            .unwrap()
        }
        .with_client_statement(Some(statement.decision().clone()));
        let output = if mode == "startup" {
            None
        } else {
            Some(exposed(&consumer).await)
        };
        let error = QueryExecutionError::from_execution(
            novarocks_coordination_types::ExecutionFailureInput::new(
                novarocks_coordination_types::QueryFailureReason::ResultProtocol.failure_fact(),
                novarocks_execution_types::SafeDetail::truncating("original read failed"),
                novarocks_coordination_types::ExecutionFailureSite::Coordinator,
            ),
        );
        let input = error.execution_failure().unwrap();
        assert_eq!(
            (input.descriptor().errno, input.descriptor().sqlstate),
            (1105, "HY000")
        );
        assert!(matches!(
            consumer
                .execute(ConsumerEffect::PublishFailure(error.clone()))
                .await,
            ConsumerFact::Applied
        ));
        assert_eq!(statement.decision().first().is_some(), mode == "exposed");
        if let Some(output) = output {
            assert_eq!(output.failure_view().unwrap().current(), Some(error));
        }
        assert!(!consumer.supervised_failure_for_test());
        drop((consumer, statement));
    }
}

#[test]
fn missing_rows_runtime_keeps_original_query_6_execution_presentation_without_task_location() {
    use novarocks_coordination_types::{
        ExecutionFailureSite, QueryExecutionErrorKind, QueryFailureReason,
    };
    // The same pure author is invoked by the public Core's initial
    // activation-result sequences. Presentation remains QA-owned.
    let error = novarocks_logical_execution::failure::missing_rows_runtime();
    assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
    let input = error.execution_failure().unwrap();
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
        "backend activated a row execution without its root result runtime"
    );
}
