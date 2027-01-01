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

use futures::FutureExt;
use novarocks_execution_types::{
    AttemptId, FinalTaskInfo, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query::preparation::manifest_projection::StatementExecutionProjection;
use novarocks_query::{
    query_control::{
        ClientQueryDescription, ClientQueryDetailLookup, ClientQueryLifecyclePort,
        ClientQueryRegistration, ClientQueryStart, ClientQueryTime, QueryApplicationControl,
        StatementDetailAttempt, StatementDetailMissingReason, StatementDetailOperators,
        StatementDetailTask, StatementDetailWorker, StatementExecutionWriter, StatementStagePlan,
    },
    session_control::{QueryControlService, SessionIdentity},
};
use novarocks_query_admission::AdmissionConfig;
use novarocks_query_results::ResultWindowAlias;
use novarocks_sql::compiler::{DisplayNodeKind, PlanDisplay};
use std::sync::Arc;

/// What a sorted read of one table may show. The planner finishes the fragment
/// that merges the rows last, so its id is not the public number.
pub(crate) fn plan_display() -> PlanDisplay {
    use novarocks_functions::testkit::{TextIdentity, installed_bundles};
    let plan = novarocks_sql_testkit::sql_source_in(
        installed_bundles(&[&TextIdentity]),
        "SELECT k FROM fixture ORDER BY k",
        arrow::datatypes::DataType::Int64,
    );
    let draft = plan.display().expect("the plan is executed");
    draft.allow();
    draft.publish()
}

/// One output execution of `plan_display`.
pub(crate) struct OutputGraph {
    /// One Task on every worker, in the order of the partitions.
    pub leaves: Vec<TaskIdentity>,
}

impl OutputGraph {
    pub(crate) fn register(
        writer: &StatementExecutionWriter,
        window: &ResultWindowAlias,
        execution: QueryId,
        workers: &[StatementDetailWorker],
    ) -> Self {
        let display = plan_display();
        let number = |output| {
            let mut found = display
                .fragments()
                .filter(|fragment| (fragment.root().kind == DisplayNodeKind::Output) == output);
            let id = found.next().unwrap().id().get();
            assert!(found.next().is_none(), "one fragment on each side");
            id
        };
        let (merge, leaf) = (number(true), number(false));
        assert_ne!(merge, 0);
        let execution = QueryExecutionId::new(execution, AttemptId::new(1).unwrap()).unwrap();
        let task = |stage, task, worker: &StatementDetailWorker| {
            TaskIdentity::new(
                execution,
                StageId::new(stage).unwrap(),
                TaskId::new(task).unwrap(),
                worker.process,
            )
        };
        let root = task(9, 1, &workers[0]);
        let leaves: Vec<_> = workers
            .iter()
            .zip(2..)
            .map(|(worker, id)| task(4, id, worker))
            .collect();
        let bytes =
            StatementExecutionWriter::attempt_retention_bytes(2, [(1, 1), (leaves.len(), 0)])
                .unwrap();
        writer
            .register_retained_attempt(
                root,
                vec![
                    StatementStagePlan {
                        stage: root.stage_id(),
                        fragment: merge,
                        number: 0,
                        tasks: [root].into(),
                        upstream: [leaves[0].stage_id()].into(),
                        table_scan: false,
                    },
                    StatementStagePlan {
                        stage: leaves[0].stage_id(),
                        fragment: leaf,
                        number: 1,
                        tasks: leaves.clone().into(),
                        upstream: Box::new([]),
                        table_scan: true,
                    },
                ],
                true,
                None,
                window.track_payload_bytes(bytes).unwrap(),
            )
            .unwrap();
        writer
            .register_plan_display(execution, display, workers.to_vec())
            .unwrap();
        Self { leaves }
    }
}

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
                    fragment: 0,
                    number: 0,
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
        let workload =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        workload.admission.open();
        let application = Arc::new(QueryApplicationControl::default());
        let control = QueryControlService::new(application.clone());
        let time = ClientQueryTime::now();
        let identity = || novarocks_query::identity::StatementIdentity::declared("root").unwrap();
        let registration = control
            .register_client_query(
                control.mint_client_query_id(),
                identity(),
                Default::default(),
                None,
                time,
            )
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
            .begin_queued_governed_query_statement(session.token(), &workload, None, None, None)
            .now_or_never()
            .expect("available statement slot")
            .unwrap();
        let writer = control
            .statement_execution_writer(statement.token())
            .unwrap();
        let window = statement
            .execution_owner_slot()
            .as_ref()
            .unwrap()
            .results()
            .preparation();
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

    pub(crate) fn window(&self) -> &ResultWindowAlias {
        &self.window
    }

    pub(crate) fn output(&self) -> (ClientQueryDescription, Option<StatementDetailAttempt>) {
        let now = ClientQueryTime::now();
        let id = self.registration.id().as_str();
        let (query, _) = self.control.query_owner(id, now).expect("a live query");
        self.control
            .describe_client_query_output(&query, now)
            .expect("a live query")
    }

    pub(crate) fn projection(&self) -> StatementExecutionProjection {
        StatementExecutionProjection {
            writer: self.writer.clone(),
            output: true,
            retention: Some(self.window.clone()),
        }
    }

    pub(crate) fn task(&self, task: TaskIdentity) -> StatementDetailTask {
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
        rows.find(|row| row.identity == task).unwrap().clone()
    }

    pub(crate) fn missing(&self, task: TaskIdentity) -> StatementDetailMissingReason {
        match self.task(task).operators {
            StatementDetailOperators::Missing(reason) => reason,
            StatementDetailOperators::Available(_) => panic!("{task} has operator details"),
        }
    }

    pub(crate) fn available(&self, task: TaskIdentity) -> Arc<FinalTaskInfo> {
        match self.task(task).operators {
            StatementDetailOperators::Available(info) => info,
            StatementDetailOperators::Missing(reason) => panic!("{task} is missing: {reason:?}"),
        }
    }
}
