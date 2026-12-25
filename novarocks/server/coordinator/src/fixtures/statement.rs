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

//! A live governed statement that receives final counters and operator details.

use crate::query_execution::logical_execution::StatementExecutionProjection;
use futures::FutureExt;
use novarocks_execution_types::{FinalTaskInfo, TaskIdentity};
use novarocks_query::{
    query_control::{
        ClientQueryDetailLookup, ClientQueryLifecyclePort, ClientQueryRegistration,
        ClientQueryStart, ClientQueryTime, QueryApplicationControl, StatementDetailMissingReason,
        StatementDetailOperators, StatementExecutionWriter, StatementStagePlan,
    },
    session_control::{QueryControlService, SessionIdentity},
};
use novarocks_workload_control::{ResultWindowAlias, WorkloadConfig, WorkloadControl};
use std::sync::Arc;

/// A governed statement whose original writer registered every Task.
pub(crate) struct Details {
    control: Arc<QueryApplicationControl>,
    registration: ClientQueryRegistration,
    writer: StatementExecutionWriter,
    window: ResultWindowAlias,
    _retained: Box<dyn std::any::Any>,
}

impl Details {
    /// Every Task belongs to one stage, as the production graph would declare.
    pub(crate) fn new(tasks: &[TaskIdentity]) -> Self {
        let details = Self::open();
        let bytes =
            StatementExecutionWriter::attempt_retention_bytes(1, [(tasks.len(), 0)]).unwrap();
        details
            .writer
            .register_retained_attempt(
                tasks[0],
                vec![StatementStagePlan {
                    stage: tasks[0].stage_id(),
                    tasks: tasks.into(),
                    upstream: Box::new([]),
                    table_scan: true,
                }],
                true,
                None,
                details.window.track_payload_bytes(bytes).unwrap(),
            )
            .unwrap();
        details
    }

    /// The original activation registers its own graph.
    pub(crate) fn open() -> Self {
        let workload = WorkloadControl::try_new_counted(WorkloadConfig::default()).unwrap();
        workload.owner.mark_ready().unwrap();
        let application = Arc::new(QueryApplicationControl::default());
        let control = QueryControlService::new(application.clone());
        let time = ClientQueryTime::now();
        let identity = || novarocks_query::identity::StatementIdentity::declared("root").unwrap();
        let registration = control
            .register_client_query(control.mint_client_query_id(), identity(), None, None, time)
            .unwrap();
        let ClientQueryStart::Claimed(claim) = control.claim_client_query(&registration, time)
        else {
            panic!("the registered query enters its session")
        };
        let session = control
            .register_claimed_session(
                SessionIdentity::client_statement(registration.id().clone(), identity()),
                claim,
            )
            .unwrap();
        let mut statement = control
            .begin_queued_governed_query_statement(
                session.token(),
                &workload.root_admission,
                None,
                None,
                None,
            )
            .now_or_never()
            .expect("available statement slot")
            .unwrap();
        let writer = control
            .statement_execution_writer(statement.token())
            .unwrap();
        let window =
            ResultWindowAlias::from_root_owner(statement.execution_owner_slot().as_ref().unwrap())
                .unwrap();
        Self {
            control: application,
            registration,
            writer,
            window,
            _retained: Box::new((workload, session, statement)),
        }
    }

    pub(crate) fn writer(&self) -> &StatementExecutionWriter {
        &self.writer
    }

    pub(crate) fn projection(&self) -> StatementExecutionProjection {
        StatementExecutionProjection {
            writer: self.writer.clone(),
            output: true,
            retention: Some(self.window.clone()),
        }
    }

    pub(crate) fn operators(&self, task: TaskIdentity) -> StatementDetailOperators {
        let now = ClientQueryTime::now();
        let id = self.registration.id().as_str();
        let (query, _) = self.control.query_owner(id, now).expect("a live query");
        let ClientQueryDetailLookup::Found(detail) =
            self.control.observe_client_query_detail(&query, false, now)
        else {
            panic!("the live query is visible")
        };
        let mut rows = detail.attempts[0]
            .stages
            .iter()
            .flat_map(|stage| &stage.tasks);
        rows.find(|row| row.identity == task)
            .unwrap()
            .operators
            .clone()
    }

    pub(crate) fn missing(&self, task: TaskIdentity) -> StatementDetailMissingReason {
        match self.operators(task) {
            StatementDetailOperators::Missing(reason) => reason,
            StatementDetailOperators::Available(_) => panic!("{task} has operator details"),
        }
    }

    pub(crate) fn available(&self, task: TaskIdentity) -> Arc<FinalTaskInfo> {
        match self.operators(task) {
            StatementDetailOperators::Available(info) => info,
            StatementDetailOperators::Missing(reason) => panic!("{task} is missing: {reason:?}"),
        }
    }
}
