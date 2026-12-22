// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Observe a real governed statement backed by its own result window.

use novarocks_execution_types::TaskIdentity;
use novarocks_query::query_control::StatementExecutionSnapshot;
use novarocks_query::query_control::{
    ClientQueryConclusion, ClientQueryStart, ClientQueryTime, QueryApplicationControl,
    StatementExecutionWriter, StatementStagePlan, USER_CANCELED,
};
use novarocks_query::session_control::{
    GovernedStatementFinishOutcome, QueryControlService, SessionIdentity,
};
use novarocks_workload_control::{ResultWindowAlias, WorkloadConfig, WorkloadControl};
use std::sync::Arc;

pub(in crate::task_execution) fn with_statement(
    task: TaskIdentity,
    apply: impl FnOnce(&StatementExecutionWriter),
) -> StatementExecutionSnapshot {
    let workload = WorkloadControl::try_new_counted(WorkloadConfig::default()).unwrap();

    workload.owner.mark_ready().unwrap();
    let control = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
    let time = ClientQueryTime::now();
    let registration = control
        .register_client_query(
            control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            None,
            None,
            time,
        )
        .unwrap();
    let ClientQueryStart::Claimed(claim) = control.claim_client_query(&registration, time) else {
        panic!("same registered client query must enter its original session");
    };
    let session = control
        .register_claimed_session(
            SessionIdentity::client_statement(
                registration.id().clone(),
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            ),
            claim,
        )
        .unwrap();
    let mut statement =
        futures::FutureExt::now_or_never(control.begin_queued_governed_query_statement(
            session.token(),
            &workload.root_admission,
            None,
            None,
            None,
        ))
        .expect("available statement slot")
        .unwrap();
    let writer = control
        .statement_execution_writer(statement.token())
        .unwrap();
    let root_window =
        ResultWindowAlias::from_root_owner(statement.execution_owner_slot().as_ref().unwrap())
            .unwrap();
    let stage = task.stage_id();
    let charge = root_window
        .track_payload_bytes(
            StatementExecutionWriter::attempt_retention_bytes(1, [(1, 0)]).unwrap(),
        )
        .unwrap();
    writer
        .register_retained_attempt(
            task,
            vec![StatementStagePlan {
                stage,
                tasks: Box::new([task]),
                upstream: Box::new([]),
                table_scan: true,
            }],
            true,
            None,
            charge,
        )
        .unwrap();
    apply(&writer);
    let conclusion = ClientQueryConclusion::Failed(USER_CANCELED);
    assert_eq!(
        control.settle_client_query(&registration, conclusion.clone(), time),
        Some(conclusion)
    );
    let snapshot = registration.execution_snapshot();
    registration.release_execution_delivery();
    drop(writer);
    drop(root_window);
    assert_eq!(
        statement.protocol_fail(),
        GovernedStatementFinishOutcome::ProtocolFailed
    );
    snapshot
}
