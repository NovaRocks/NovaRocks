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

//! Mechanical finite SQL submissions supplied by each scenario owner.

use crate::scenario::ScenarioContext;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    QueryLifecycleStatementObservation, TestClusterOwner,
    test_sessions::{ClusterTestSessionPlan, RoleLaunchReference, RoleSlot},
};
use novarocks_dev_controls::memory::{PROBE_DOMAIN, ProbePlan, ProbeWindow, TaskHold};
use novarocks_dev_controls::session::DomainGrant;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Mutex,
    time::Instant,
};

pub(in crate::scenarios) struct StatementSpec {
    pub sql: String,
    pub faults: Vec<(usize, &'static str)>,
    pub observations: Vec<(usize, &'static str, Option<u64>)>,
}
#[derive(Clone)]
pub(in crate::scenarios) struct SelectedStatement {
    pub sql: String,
    pub token: String,
    pub faults: Vec<(usize, &'static str)>,
    pub deadline: Instant,
}
impl SelectedStatement {
    fn verify_submission(&self, sql: &str, deadline: Instant) -> Result<()> {
        ensure!(sql == self.sql, "SQL differs from its frozen Submission");
        ensure!(
            deadline == self.deadline && Instant::now() < self.deadline,
            "SQL original deadline changed or expired"
        );
        Ok(())
    }
    pub fn activate_deferred_faults(&self, context: &mut ScenarioContext) -> Result<()> {
        self.verify_submission(&self.sql, context.deadline())?;
        ensure!(
            !self.faults.is_empty(),
            "selected statement declares no deferred action"
        );
        for &(index, kind) in &self.faults {
            ensure!(
                kind == "task-execution-failure-after-visible-prefix",
                "selected action is not deferred"
            );
            context
                .handle()
                .activate_selected_deferred_query_lifecycle_fault(index, kind, &self.token)?;
        }
        Ok(())
    }

    /// The POST has returned its query id, but its first GET has not started.
    pub fn arm_client_query(
        &self,
        context: &mut ScenarioContext,
        client_query_id: &str,
        sql: &str,
    ) -> Result<QueryLifecycleStatementObservation> {
        let deadline = context.deadline();
        self.arm_client_query_on(context.handle(), client_query_id, sql, deadline)
    }

    /// The explicit handle is the selected secondary cluster.
    pub fn arm_client_query_on(
        &self,
        handle: &mut dyn TestClusterOwner,
        client_query_id: &str,
        sql: &str,
        original_deadline: Instant,
    ) -> Result<QueryLifecycleStatementObservation> {
        self.verify_submission(sql, original_deadline)?;
        for &(index, kind) in &self.faults {
            handle.arm_selected_query_lifecycle_fault(index, kind, &self.token)?;
        }
        handle.arm_selected_statement_observation_for_client_query(
            &self.token,
            client_query_id,
            &self.sql,
            self.deadline,
        )
    }

    pub fn arm_pending(
        &self,
        context: &mut ScenarioContext,
        pending: novarocks_test_trino_client::PendingStatement,
        sql: &str,
    ) -> Result<(
        novarocks_test_trino_client::PendingStatement,
        QueryLifecycleStatementObservation,
    )> {
        let deadline = context.deadline();
        self.arm_pending_on(context.handle(), pending, sql, deadline)
    }

    /// Retain the original unstarted POST across exact arm/refusal on this peer.
    pub fn arm_pending_on(
        &self,
        handle: &mut dyn TestClusterOwner,
        pending: novarocks_test_trino_client::PendingStatement,
        sql: &str,
        original_deadline: Instant,
    ) -> Result<(
        novarocks_test_trino_client::PendingStatement,
        QueryLifecycleStatementObservation,
    )> {
        let cancel = pending.cancel_handle();
        match self.arm_client_query_on(handle, &pending.query_id, sql, original_deadline) {
            Ok(observation) => Ok((pending, observation)),
            Err(primary) => match cancel.delete(self.deadline) {
                Ok(()) => Err(primary),
                Err(cleanup) => Err(PendingArmCleanupFailure { primary, cleanup }.into()),
            },
        }
    }
}
#[derive(Debug)]
struct PendingArmCleanupFailure {
    primary: anyhow::Error,
    cleanup: novarocks_test_trino_client::StatementFailure,
}
impl std::fmt::Display for PendingArmCleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:#}; cancel original unstarted query after arm refusal: {}",
            self.primary, self.cleanup
        )
    }
}
impl std::error::Error for PendingArmCleanupFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}

struct Launch {
    reference: RoleLaunchReference,
    grants: Vec<DomainGrant>,
}
fn add(launch: &mut Launch, domain: &str, parameters: serde_json::Value) -> String {
    let id = format!("{domain}-{}", launch.grants.len());
    launch.grants.push(DomainGrant {
        domain: domain.into(),
        grant_id: id.clone(),
        parameters,
    });
    id
}
#[derive(Default)]
pub(super) struct MemorySchedule {
    /// First SQL reserved for a replacement coordinator. Backends survive.
    pub restart_at: Option<usize>,
    pub probes: Vec<(ProbePlan, std::ops::Range<usize>)>,
    pub pages: Vec<(
        novarocks_dev_controls::memory::PageWindow,
        std::ops::Range<usize>,
    )>,
    pub tasks: BTreeMap<(usize, usize), TaskHold>,
}

struct Frozen {
    windows: Vec<ProbeWindow>,
    pages: Vec<novarocks_dev_controls::memory::PageWindow>,
    statements: Vec<SelectedStatement>,
    _root: PathBuf,
    _references: BTreeMap<RoleSlot, RoleLaunchReference>,
    _replacement_references: Vec<RoleLaunchReference>,
    used: BTreeSet<usize>,
}
#[derive(Default)]
pub(in crate::scenarios) struct SqlIntentOwner {
    frozen: Mutex<Option<Frozen>>,
    observe_split_windows: bool,
}
/// The test creates this file before the statement and removes it to let the
/// held split source go on.
pub(super) const SPLIT_OPEN_TRIGGER: &str = "iceberg-manifest-split-open.trigger";

#[derive(Clone, Copy)]
pub(in crate::scenarios) enum SplitHold {
    /// Before the source opens. The execution has not started.
    Open,
    /// Before its first batch. The rest of the execution runs.
    FirstBatch,
}

#[derive(Clone)]
pub(in crate::scenarios) struct ManifestSplitOpenTarget {
    pub hold: SplitHold,
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub barrier_directory: PathBuf,
}

#[derive(Clone, Copy)]
pub(super) enum ControlRpcAction<'a> {
    RefuseCreate,
    AttemptPanic,
    HoldDial(&'a std::path::Path),
}

#[derive(Clone, Copy)]
enum StatementRefinement<'a> {
    Memory(
        &'a MemorySchedule,
        Option<&'a super::direct_execution_controls::DirectIntentOwner>,
    ),
    BeforeSchemaFailure,
    RootObservation,
    FeedbackRejection,
    RemoteWriterSender(usize),
    MarkJoinBuild(usize),
    TerminalSplitReplay(usize),
    WorkerDrain(usize, &'a super::work_termination::Gate),
    ManifestSplitOpen(&'a [ManifestSplitOpenTarget]),
    SubscriptionLiveness(&'a [(usize, &'static str)]),
    ControlRpc(ControlRpcAction<'a>),
    StatementWork(&'a [(usize, &'static str)]),
}
impl SqlIntentOwner {
    pub(super) fn for_large_reads() -> Self {
        Self {
            observe_split_windows: true,
            ..Default::default()
        }
    }
    pub fn freeze(
        &self,
        specs: Vec<StatementSpec>,
        replacements: &[usize],
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_internal(specs, replacements, cluster_size, deadline, None)
    }

    /// Grants the target backend's first coordinated drain while the selected
    /// SQL uses its original finite creation header rendezvous.
    pub fn freeze_worker_drain(
        &self,
        join: &super::work_termination::Gate,
        spec: StatementSpec,
        backend: usize,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_internal(
            vec![spec],
            &[backend],
            cluster_size,
            deadline,
            Some(StatementRefinement::WorkerDrain(backend, join)),
        )
    }

    /// Retain the original FE RpcTrust identity through its existing finite
    /// role-session grant. This observation never authorizes a Root action.
    pub fn freeze_root_observation(
        &self,
        specs: Vec<StatementSpec>,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::RootObservation),
        )
    }

    /// Coordinate the first declared Root failure with the original FE protocol handoff.
    pub fn freeze_before_schema_failure(
        &self,
        specs: Vec<StatementSpec>,
        replacements: &[usize],
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        ensure!(
            specs.first().is_some_and(|spec| spec
                .faults
                .iter()
                .any(|(_, kind)| *kind == "root-task-execution-failure-before-data")),
            "before-schema handoff requires the declared first Root failure"
        );
        self.freeze_internal(
            specs,
            replacements,
            cluster_size,
            deadline,
            Some(StatementRefinement::BeforeSchemaFailure),
        )
    }

    /// Refine the existing pair of actions to one actual remote writer Task.
    pub fn freeze_remote_writer_sender(
        &self,
        specs: Vec<StatementSpec>,
        statement_index: usize,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        let selected = specs
            .get(statement_index)
            .context("remote writer statement is absent")?;
        let expected = (0..cluster_size)
            .flat_map(|index| {
                [
                    (index, "task-execution-failure"),
                    (index, "create-task-before-worker-hold"),
                ]
            })
            .collect::<BTreeSet<_>>();
        ensure!(
            selected.faults.iter().copied().collect::<BTreeSet<_>>() == expected,
            "remote writer selection requires its declared hold/failure candidates on each actual backend"
        );
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::RemoteWriterSender(statement_index)),
        )
    }

    pub fn freeze_mark_join_build(
        &self,
        specs: Vec<StatementSpec>,
        statement_index: usize,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        let selected = specs
            .get(statement_index)
            .context("mark join statement is absent")?;
        ensure!(
            selected.faults.iter().copied().collect::<BTreeSet<_>>()
                == (0..cluster_size)
                    .map(|index| (index, "join-build-before-publish-hold"))
                    .collect(),
            "mark join hold requires finite candidates on actual roles"
        );
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::MarkJoinBuild(statement_index)),
        )
    }

    pub fn freeze_feedback_rejection(
        &self,
        spec: StatementSpec,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_internal(
            vec![spec],
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::FeedbackRejection),
        )
    }

    /// Hold the selected terminal status on the RPC stream until the original request returns.
    pub fn freeze_terminal_split_replay(
        &self,
        specs: Vec<StatementSpec>,
        statement_index: usize,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        let selected = specs
            .get(statement_index)
            .context("terminal split replay statement is absent")?;
        ensure!(
            selected
                .faults
                .iter()
                .filter(|(_, kind)| *kind == "task-update-terminal-ack-drop")
                .count()
                == 1,
            "terminal split replay requires one declared terminal TaskUpdate ACK drop"
        );
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::TerminalSplitReplay(statement_index)),
        )
    }

    pub fn freeze_manifest_split_open(
        &self,
        specs: Vec<StatementSpec>,
        targets: &[ManifestSplitOpenTarget],
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        ensure!(
            specs.len() == targets.len(),
            "split-open targets must bind each selected statement"
        );
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::ManifestSplitOpen(targets)),
        )
    }

    pub(super) fn freeze_subscription_liveness(
        &self,
        specs: Vec<StatementSpec>,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_subscription_with_holds(specs, &[], cluster_size, deadline)
    }

    pub(super) fn freeze_subscription_with_holds(
        &self,
        specs: Vec<StatementSpec>,
        holds: &[(usize, &'static str)],
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::SubscriptionLiveness(holds)),
        )
    }

    pub(super) fn freeze_control_rpc(
        &self,
        specs: Vec<StatementSpec>,
        cluster_size: usize,
        deadline: Instant,
        action: ControlRpcAction<'_>,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::ControlRpc(action)),
        )
    }
    pub(super) fn freeze_statement_work(
        &self,
        specs: Vec<StatementSpec>,
        holds: &[(usize, &'static str)],
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::StatementWork(holds)),
        )
    }

    pub(super) fn hold_directory(&self, selected: &SelectedStatement) -> Result<PathBuf> {
        let owner = self
            .frozen
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL intent owner poisoned"))?;
        let frozen = owner.as_ref().context("SQL intent not frozen")?;
        ensure!(frozen.statements.iter().any(|statement| statement.token == selected.token && statement.sql == selected.sql),
            "Statement hold does not name the selected submission");
        let directory = frozen._root.join(&selected.token);
        ensure!(
            directory.is_dir(),
            "Selected submission has no statement hold"
        );
        Ok(directory)
    }

    pub(super) fn freeze_memory(
        &self,
        mut specs: Vec<StatementSpec>,
        schedule: &MemorySchedule,
        receivers: Option<&super::direct_execution_controls::DirectIntentOwner>,
        size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        for (&(statement, backend), hold) in &schedule.tasks {
            hold.validate().map_err(anyhow::Error::msg)?;
            specs
                .get_mut(statement)
                .context("memory hold outside SQL plan")?
                .faults
                .push((
                    backend,
                    novarocks_dev_controls::QueryLifecycleFaultKind::TaskMemoryHold.as_str(),
                ));
        }
        self.freeze_internal(
            specs,
            &[],
            size,
            deadline,
            Some(StatementRefinement::Memory(schedule, receivers)),
        )
    }

    pub(super) fn task_signals(
        &self,
        statement: &SelectedStatement,
        worker: usize,
    ) -> Result<novarocks_dev_controls::memory::TaskSignals> {
        let owner = self
            .frozen
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL intent owner poisoned"))?;
        let frozen = owner.as_ref().context("SQL intent not frozen")?;
        ensure!(
            frozen.statements.iter().any(|s| s.token == statement.token
                && s.sql == statement.sql
                && s.faults.contains(&(worker, "task-memory-hold"))),
            "no memory hold for original submission"
        );
        novarocks_dev_controls::memory::TaskSignals::new(&frozen._root, &statement.token, worker)
            .map_err(anyhow::Error::msg)
    }

    pub(super) fn page_window(
        &self,
        index: usize,
    ) -> Result<novarocks_dev_controls::memory::PageWindow> {
        let owner = self
            .frozen
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL intent owner poisoned"))?;
        owner
            .as_ref()
            .context("SQL intent not frozen")?
            .pages
            .get(index)
            .cloned()
            .context("undeclared page window")
    }

    pub(super) fn probe_window(&self, index: usize) -> Result<ProbeWindow> {
        let owner = self
            .frozen
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL intent owner poisoned"))?;
        owner
            .as_ref()
            .context("SQL intent not frozen")?
            .windows
            .get(index)
            .cloned()
            .context("undeclared memory probe window")
    }

    fn freeze_internal(
        &self,
        specs: Vec<StatementSpec>,
        replacements: &[usize],
        cluster_size: usize,
        deadline: Instant,
        refinement: Option<StatementRefinement<'_>>,
    ) -> Result<ClusterTestSessionPlan> {
        let mut owner = self
            .frozen
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL intent owner poisoned"))?;
        ensure!(owner.is_none(), "SQL intent already frozen");
        ensure!(
            cluster_size == 3 && !specs.is_empty(),
            "SQL requires statements and 1FE+3BE"
        );
        let holds = match refinement {
            Some(
                StatementRefinement::StatementWork(holds)
                | StatementRefinement::SubscriptionLiveness(holds),
            ) => holds,
            _ => &[],
        };
        let mut selected = BTreeSet::new();
        for &(index, point) in holds {
            ensure!(
                index < specs.len()
                    && selected.insert(index)
                    && matches!(
                        point,
                        novarocks_dev_controls::HOLD_FE_COMMAND
                            | novarocks_dev_controls::HOLD_FEEDBACK_READ
                            | novarocks_dev_controls::HOLD_REST_HANDOFF
                            | novarocks_dev_controls::HOLD_COMMITTED_CLEANUP
                    ),
                "Invalid or duplicate statement hold"
            );
        }
        let mut plan = ClusterTestSessionPlan::new(deadline)?;
        let root = plan.reserve_transport("query-lifecycle-faults")?;
        let mut launches = BTreeMap::new();
        for role in
            std::iter::once(RoleSlot::Coordinator).chain((0..cluster_size).map(RoleSlot::Backend))
        {
            launches.insert(
                role,
                Launch {
                    reference: plan.reserve_launch(role)?,
                    grants: vec![],
                },
            );
        }
        let secret = plan.fresh_domain_secret()?;
        let mut observation = json!({"action":"observe","bearer_secret":secret});
        let mut rejection_token = None;
        if matches!(refinement, Some(StatementRefinement::FeedbackRejection)) {
            let token = plan.fresh_domain_secret()?;
            observation["feedback_rejection_token"] = json!(token);
            rejection_token = Some(token);
        }
        add(
            launches.get_mut(&RoleSlot::Coordinator).unwrap(),
            "statement-observation",
            observation,
        );
        if matches!(refinement, Some(StatementRefinement::RootObservation)) {
            add(
                launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                "root-observation",
                json!({"action":"observe"}),
            );
        }
        let mut statements = vec![];
        for (statement_index, spec) in specs.into_iter().enumerate() {
            if let Some(StatementRefinement::Memory(schedule, _)) = refinement
                && schedule.restart_at == Some(statement_index)
            {
                ensure!(
                    statement_index != 0 && schedule.probes.is_empty() && schedule.pages.is_empty(),
                    "Coordinator replacement requires independent statement actions"
                );
                let current = launches.get_mut(&RoleSlot::Coordinator).unwrap();
                let replacement = plan.reserve_launch(RoleSlot::Coordinator)?;
                plan.authorize_launch(
                    &current.reference,
                    std::mem::take(&mut current.grants),
                    vec![
                        ("novarocks-server".into(), "test-controls".into()),
                        ("novarocks-coordinator".into(), "test-controls".into()),
                    ],
                )?;
                current.reference = replacement;
                add(
                    current,
                    "statement-observation",
                    json!({"action":"observe","bearer_secret":plan.fresh_domain_secret()?}),
                );
            }
            ensure!(
                !spec.sql.trim().is_empty(),
                "SQL submission must be complete"
            );
            let token = match rejection_token.take() {
                Some(token) => token,
                None => plan.fresh_domain_secret()?,
            };
            if self.observe_split_windows {
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "control-rpc",
                    json!({"token":token, "action":"observe", "barrier":null}),
                );
            }
            if let Some(&(_, point)) = holds.iter().find(|&&(index, _)| index == statement_index) {
                use sha2::{Digest, Sha256};
                let directory = root.join(&token);
                std::fs::create_dir(&directory)?;
                let digest: [u8; 32] = Sha256::digest(spec.sql.as_bytes()).into();
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    novarocks_dev_controls::STATEMENT_WORK_HOLD_DOMAIN,
                    json!({
                        "action":point, "token":token,
                        "sql_sha256":digest, "directory":directory,
                    }),
                );
            }
            if let Some(StatementRefinement::WorkerDrain(backend, _)) = refinement {
                let launch = launches
                    .get_mut(&RoleSlot::Backend(backend))
                    .context("Worker drain target is not in the selected topology")?;
                add(
                    launch,
                    novarocks_dev_controls::ROLE_LIFECYCLE_DOMAIN,
                    json!({"point": novarocks_dev_controls::ROLE_AFTER_WORKER_DRAIN, "token": token}),
                );
            }
            if matches!(
                refinement,
                Some(StatementRefinement::SubscriptionLiveness(_))
            ) && statement_index == 0
            {
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "control-rpc",
                    json!({"token":token,"action":"subscription-liveness"}),
                );
                for index in 0..cluster_size {
                    add(
                        launches.get_mut(&RoleSlot::Backend(index)).unwrap(),
                        "subscription-probe",
                        json!({"action":"subscription-liveness"}),
                    );
                }
            }
            if let Some(StatementRefinement::ControlRpc(action)) = refinement
                && (statement_index == 0 || matches!(action, ControlRpcAction::HoldDial(_)))
            {
                let (action, barrier) = match action {
                    ControlRpcAction::RefuseCreate => ("refuse-create", None),
                    ControlRpcAction::AttemptPanic => ("attempt-panic", None),
                    ControlRpcAction::HoldDial(path) if statement_index == 0 => {
                        ("hold-dial", Some(path))
                    }
                    ControlRpcAction::HoldDial(_) => ("observe", None),
                };
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "control-rpc",
                    json!({"token":token,"action":action,"barrier":barrier}),
                );
            }
            if let Some(StatementRefinement::ManifestSplitOpen(targets)) = refinement {
                let target = &targets[statement_index];
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "iceberg-manifest-pruning",
                    json!({
                        "action": match target.hold {
                            SplitHold::Open => "hold-split-open",
                            SplitHold::FirstBatch => "hold-first-split-batch",
                        },
                        "token": token,
                        "catalog": target.catalog,
                        "namespace": target.namespace,
                        "table": target.table,
                        "barrier_directory": target.barrier_directory,
                    }),
                );
            }
            if matches!(refinement, Some(StatementRefinement::BeforeSchemaFailure))
                && statement_index == 0
            {
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "result-handoff",
                    json!({"action":"await-terminal-before-protocol", "statement_run_token":token}),
                );
            }
            let mut seen = BTreeSet::new();
            for &(index, kind) in &spec.faults {
                ensure!(
                    index < cluster_size && seen.insert((index, kind)),
                    "invalid or duplicate SQL fault target"
                );
                novarocks_dev_controls::QueryLifecycleFaultKind::parse(kind)
                    .context("unsupported finite Fault")?;
                let target = launches[&RoleSlot::Backend(index)].reference.clone();
                let mut bind = json!({"action":format!("bind-{kind}"),"root":root,"backend_index":index,"statement_run_token":token,"target_session_id":target.session_id,"target_process_receipt":target.process_receipt});
                let mut fault = json!({"action":kind,"root":root,"backend_index":index,"statement_run_token":token,"target_session_id":target.session_id});
                if kind == novarocks_dev_controls::QueryLifecycleFaultKind::TaskMemoryHold.as_str()
                {
                    let Some(StatementRefinement::Memory(schedule, _)) = refinement else {
                        anyhow::bail!("Task memory holds require fixed inputs");
                    };
                    let hold = schedule
                        .tasks
                        .get(&(statement_index, index))
                        .context("missing Task memory hold")?;
                    fault["memory_hold"] = json!(hold);
                }
                if matches!(refinement, Some(StatementRefinement::RemoteWriterSender(selected)) if selected == statement_index)
                {
                    bind["task_selector"] = json!("remote-writer-sender");
                    fault["task_selector"] = json!("remote-writer-sender");
                }
                if matches!(refinement,Some(StatementRefinement::MarkJoinBuild(selected)) if selected == statement_index)
                {
                    bind["task_selector"] = json!("left-mark-build");
                    fault["task_selector"] = json!("left-mark-build");
                }
                if matches!(refinement, Some(StatementRefinement::TerminalSplitReplay(selected)) if selected == statement_index)
                    && kind == "task-update-terminal-ack-drop"
                {
                    bind["hold_terminal_status_until_replay"] = json!(true);
                    fault["hold_terminal_status_until_replay"] = json!(true);
                }
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "native",
                    bind,
                );
                add(
                    launches.get_mut(&RoleSlot::Backend(index)).unwrap(),
                    "native",
                    fault,
                );
            }
            let mut seen = BTreeSet::new();
            let mut modes = BTreeMap::new();
            for (index, action, attempt) in spec.observations {
                ensure!(
                    index < cluster_size && seen.insert((index, action, attempt)),
                    "invalid or duplicate SQL observation target"
                );
                if let Some(explicit) = modes.insert((index, action), attempt.is_some()) {
                    ensure!(
                        explicit == attempt.is_some(),
                        "Execution observation cannot mix first-actual and explicit attempts"
                    );
                }
                let target = launches[&RoleSlot::Backend(index)].reference.clone();
                if self.observe_split_windows
                    && action
                        == novarocks_observation_markers::ObservationAction::ReaderMarker.as_str()
                {
                    ensure!(
                        attempt.is_none(),
                        "large reads observe their first actual attempt"
                    );
                    add(
                        launches.get_mut(&RoleSlot::Backend(index)).unwrap(),
                        "iceberg-observation",
                        json!({"action":"reader-statement-marker", "statement_run_token":token,
                            "binding_root":root, "backend_index":index, "max_markers":4096}),
                    );
                }
                let mut bind = json!({"action":format!("bind-{action}"),"root":root,"backend_index":index,"statement_run_token":token,"target_session_id":target.session_id,"target_process_receipt":target.process_receipt});
                let mut observe = json!({"action":action,"root":root,"backend_index":index,"statement_run_token":token,"target_session_id":target.session_id,"max_events":16384});
                if matches!(refinement, Some(StatementRefinement::Memory(..)))
                    && action
                        == novarocks_observation_markers::ObservationAction::ExchangeSnapshot
                            .as_str()
                {
                    observe["memory_events_only"] = json!(true);
                }
                if let Some(attempt) = attempt {
                    ensure!(
                        attempt > 0,
                        "Execution observation attempt must be positive"
                    );
                    bind["attempt_id"] = json!(attempt);
                    observe["attempt_id"] = json!(attempt);
                }
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "execution-observation",
                    bind,
                );
                add(
                    launches.get_mut(&RoleSlot::Backend(index)).unwrap(),
                    "execution-observation",
                    observe,
                );
            }
            statements.push(SelectedStatement {
                sql: spec.sql,
                token,
                faults: spec.faults,
                deadline,
            });
        }
        let mut windows = vec![];
        let mut pages = vec![];
        if let Some(StatementRefinement::Memory(schedule, _)) = refinement {
            let mut used = BTreeSet::new();
            for (index, (input, range)) in schedule.pages.iter().enumerate() {
                let mut window = input.clone();
                let participants = statements
                    .get(range.clone())
                    .context("page participants outside SQL plan")?;
                ensure!(
                    !participants.is_empty()
                        && range.clone().all(|i| used.insert(i)
                            && schedule.tasks.contains_key(&(i, window.backend_index))),
                    "invalid page action participants"
                );
                window.root = root.clone();
                window.directory = plan.reserve_transport(&format!("memory-pages-{index}"))?;
                window.participants = participants.iter().map(|s| s.token.clone()).collect();
                add(
                    launches
                        .get_mut(&RoleSlot::Backend(window.backend_index))
                        .context("missing page Worker")?,
                    novarocks_dev_controls::memory::PAGE_DOMAIN,
                    json!(window),
                );
                pages.push(window);
            }
            used.clear();
            for (index, (mode, range)) in schedule.probes.iter().enumerate() {
                let participants = statements
                    .get(range.clone())
                    .context("probe participants outside SQL plan")?;
                ensure!(
                    !participants.is_empty() && range.clone().all(|i| used.insert(i)),
                    "invalid or reused probe participant"
                );
                let window = ProbeWindow {
                    plan: *mode,
                    directory: plan.reserve_transport(&format!("memory-probes-{index}"))?,
                    participants: participants
                        .iter()
                        .map(|statement| statement.token.clone())
                        .collect(),
                };
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    PROBE_DOMAIN,
                    json!(window),
                );
                windows.push(window);
            }
        }
        if let Some(StatementRefinement::Memory(_, Some(receivers))) = refinement {
            let target = launches
                .get_mut(&RoleSlot::Backend(0))
                .context("original receiver missing")?;
            target.grants.extend(receivers.bind_receivers(
                &plan,
                &target.reference,
                9,
                deadline,
            )?);
        }
        let references = launches
            .iter()
            .map(|(&role, launch)| (role, launch.reference.clone()))
            .collect();
        for (role, launch) in launches {
            if launch.grants.is_empty() {
                plan.authorize_ordinary_launch(&launch.reference)?;
            } else {
                let owner = match role {
                    RoleSlot::Coordinator => "novarocks-coordinator",
                    RoleSlot::Backend(_) => "novarocks-worker-server",
                };
                let mut capabilities = vec![
                    ("novarocks-server".into(), "test-controls".into()),
                    (owner.into(), "test-controls".into()),
                ];
                if launch
                    .grants
                    .iter()
                    .any(|grant| grant.domain == "iceberg-observation")
                {
                    capabilities.push(("novarocks-iceberg".into(), "test-controls".into()));
                }
                plan.authorize_launch(&launch.reference, launch.grants, capabilities)?;
            }
        }
        let mut unique = BTreeSet::new();
        let mut replacement_references = vec![];
        for &index in replacements {
            ensure!(
                index < cluster_size && unique.insert(index),
                "invalid or duplicate Replacement role"
            );
            let reference = plan.reserve_launch(RoleSlot::Backend(index))?;
            if let Some(StatementRefinement::WorkerDrain(_, join)) = refinement {
                let grant = join.arm(&plan, novarocks_dev_controls::ROLE_LISTENER_JOIN)?;
                plan.authorize_launch(
                    &reference,
                    vec![grant],
                    vec![
                        ("novarocks-server".into(), "test-controls".into()),
                        ("novarocks-worker-server".into(), "test-controls".into()),
                    ],
                )?;
            } else {
                plan.authorize_ordinary_launch(&reference)?;
            }
            replacement_references.push(reference);
        }
        plan.validate_selected_intents(cluster_size)?;
        *owner = Some(Frozen {
            windows,
            pages,
            statements,
            _root: root,
            _references: references,
            _replacement_references: replacement_references,
            used: BTreeSet::new(),
        });
        Ok(plan)
    }
    pub(super) fn retire_coordinator_if_unissued(
        &self,
        handle: &mut dyn TestClusterOwner,
    ) -> Result<()> {
        let owner = self
            .frozen
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL intent owner poisoned"))?;
        let role = RoleSlot::Coordinator;
        let reference = &owner.as_ref().context("SQL intent not frozen")?._references[&role];
        handle.retire_unissued_role_launch_if_reserved(role, reference)?;
        Ok(())
    }

    pub fn take(&self, index: usize) -> Result<SelectedStatement> {
        let mut owner = self
            .frozen
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL intent owner poisoned"))?;
        let frozen = owner
            .as_mut()
            .context("SQL intent was not frozen before launch")?;
        let statement = frozen
            .statements
            .get(index)
            .context("submission is outside finite SQL plan")?
            .clone();
        ensure!(
            frozen.used.insert(index),
            "SQL submission was already selected"
        );
        Ok(statement)
    }
}

#[cfg(test)]
mod tests;
