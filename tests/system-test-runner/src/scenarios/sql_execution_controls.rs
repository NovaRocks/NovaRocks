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
struct Frozen {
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
#[derive(Clone)]
pub(in crate::scenarios) struct ManifestSplitOpenTarget {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub barrier_directory: PathBuf,
}

#[derive(Clone, Copy)]
enum StatementRefinement<'a> {
    BeforeSchemaFailure,
    RootObservation,
    RemoteWriterSender(usize),
    MarkJoinBuild(usize),
    TerminalSplitReplay(usize),
    WorkerDrain(usize, &'a super::work_termination::Gate),
    ManifestSplitOpen(&'a [ManifestSplitOpenTarget]),
    ControlRpc(Option<&'a std::path::Path>),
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
    /// SQL uses its original finite post-Establish rendezvous.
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

    /// Hold the actual split input of the selected ACK drop until its exact replay.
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

    pub(super) fn freeze_control_rpc(
        &self,
        specs: Vec<StatementSpec>,
        cluster_size: usize,
        deadline: Instant,
        barrier: Option<&std::path::Path>,
    ) -> Result<ClusterTestSessionPlan> {
        self.freeze_internal(
            specs,
            &[],
            cluster_size,
            deadline,
            Some(StatementRefinement::ControlRpc(barrier)),
        )
    }
    pub(super) fn freeze_statement_work(
        &self,
        specs: Vec<StatementSpec>,
        holds: &[(usize, &'static str)],
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<ClusterTestSessionPlan> {
        let mut selected = BTreeSet::new();
        for &(index, point) in holds {
            ensure!(
                index < specs.len()
                    && selected.insert(index)
                    && matches!(
                        point,
                        novarocks_dev_controls::HOLD_FE_COMMAND
                            | novarocks_dev_controls::HOLD_REST_HANDOFF
                            | novarocks_dev_controls::HOLD_COMMITTED_CLEANUP
                    ),
                "Invalid or duplicate statement hold"
            );
        }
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
            cluster_size == 3 && !specs.is_empty() && specs.len() <= 64,
            "SQL requires finite 1FE+3BE statements"
        );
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
        add(
            launches.get_mut(&RoleSlot::Coordinator).unwrap(),
            "statement-observation",
            json!({"action":"observe","bearer_secret":secret}),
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
            ensure!(
                !spec.sql.trim().is_empty(),
                "SQL submission must be complete"
            );
            let token = plan.fresh_domain_secret()?;
            if self.observe_split_windows {
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "control-rpc",
                    json!({"token":token, "action":"observe", "barrier":null}),
                );
            }
            if let Some(StatementRefinement::StatementWork(holds)) = refinement
                && let Some(&(_, point)) =
                    holds.iter().find(|&&(index, _)| index == statement_index)
            {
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
            if let Some(StatementRefinement::ControlRpc(barrier)) = refinement
                && (statement_index == 0 || barrier.is_some())
            {
                let action = match (statement_index, barrier) {
                    (0, None) => "refuse-create",
                    (0, Some(_)) => "hold-dial",
                    _ => "observe",
                };
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "control-rpc",
                    json!({"token":token,"action":action,"barrier":barrier.filter(|_|statement_index==0)}),
                );
            }
            if let Some(StatementRefinement::ManifestSplitOpen(targets)) = refinement {
                let target = &targets[statement_index];
                add(
                    launches.get_mut(&RoleSlot::Coordinator).unwrap(),
                    "iceberg-manifest-pruning",
                    json!({
                        "action": "hold-split-open",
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
                    bind["hold_split_consumption_until_replay"] = json!(true);
                    fault["hold_split_consumption_until_replay"] = json!(true);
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
                    RoleSlot::Backend(_) => "novarocks-native-adapter",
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
                        ("novarocks-native-adapter".into(), "test-controls".into()),
                    ],
                )?;
            } else {
                plan.authorize_ordinary_launch(&reference)?;
            }
            replacement_references.push(reference);
        }
        plan.validate_selected_intents(cluster_size)?;
        *owner = Some(Frozen {
            statements,
            _root: root,
            _references: references,
            _replacement_references: replacement_references,
            used: BTreeSet::new(),
        });
        Ok(plan)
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
mod tests {
    use super::*;
    fn spec(sql: &str) -> StatementSpec {
        StatementSpec {
            sql: sql.into(),
            faults: vec![],
            observations: vec![],
        }
    }
    fn deadline() -> Instant {
        Instant::now() + std::time::Duration::from_secs(10)
    }
    #[test]
    fn large_read_scan_hold_is_granted_only_to_the_selected_statement_and_worker() {
        let mut first = spec("SELECT * FROM a");
        first.observations = (0..3)
            .map(|i| {
                (
                    i,
                    novarocks_observation_markers::ObservationAction::ReaderMarker.as_str(),
                    None,
                )
            })
            .collect();
        let mut second = spec("SELECT * FROM b");
        second.observations = first.observations.clone();
        let hold = novarocks_dev_controls::QueryLifecycleFaultKind::SplitConsumptionHold.as_str();
        assert!(novarocks_dev_controls::parse_runner_rfo_kind(hold).is_none());
        second.faults = vec![(0, hold)];
        let owner = SqlIntentOwner::for_large_reads();
        let plan = owner
            .freeze(vec![first, second], &[], 3, deadline())
            .unwrap();
        let all = plan.planned_launch_summaries();
        let launches = all.as_array().unwrap();
        assert_eq!(launches.len(), 4);
        for launch in launches {
            let grants = launch["grants"].as_array().unwrap();
            assert_eq!(
                grants.iter().filter(|g| g["action"] == hold).count(),
                usize::from(launch["role"] == "be-0")
            );
            if launch["role"].as_str().unwrap().starts_with("be-") {
                assert_eq!(
                    grants
                        .iter()
                        .filter(|g| g["action"] == "reader-statement-marker")
                        .count(),
                    2
                );
            } else {
                assert_eq!(
                    grants
                        .iter()
                        .filter(|g| g["domain"] == "control-rpc")
                        .count(),
                    2
                );
            }
        }
        let single = owner.take(0).unwrap();
        let pressure = owner.take(1).unwrap();
        assert_ne!(single.token, pressure.token);
        assert!(single.faults.is_empty());
        assert_eq!(pressure.faults, [(0, hold)]);
    }

    #[test]
    fn statement_holds_are_frozen_for_individual_submissions_before_launch() {
        use novarocks_dev_controls::{HOLD_FE_COMMAND, HOLD_REST_HANDOFF};
        let owner = SqlIntentOwner::default();
        assert!(
            owner
                .freeze_statement_work(
                    vec![spec("SELECT 1")],
                    &[(0, HOLD_FE_COMMAND), (0, HOLD_REST_HANDOFF)],
                    3,
                    deadline()
                )
                .is_err()
        );
        let plan = owner
            .freeze_statement_work(
                vec![spec("SELECT 1"), spec("SELECT 1"), spec("SELECT 1")],
                &[(0, HOLD_FE_COMMAND), (2, HOLD_REST_HANDOFF)],
                3,
                deadline(),
            )
            .unwrap();
        let first = owner.take(0).unwrap();
        let other = owner.take(1).unwrap();
        let last = owner.take(2).unwrap();
        assert!(owner.hold_directory(&other).is_err());
        assert_ne!(
            owner.hold_directory(&first).unwrap(),
            owner.hold_directory(&last).unwrap()
        );
        drop(plan);
    }

    #[test]
    fn remote_writer_selection_declares_both_candidates_before_launch_without_touching_other_statements()
     {
        let owner = SqlIntentOwner::default();
        let mut incomplete = spec("INSERT INTO t SELECT * FROM s");
        incomplete.faults = vec![(0, "task-execution-failure")];
        assert!(
            owner
                .freeze_remote_writer_sender(vec![incomplete], 0, 3, deadline())
                .is_err()
        );
        let mut selected = spec("INSERT INTO t SELECT * FROM s");
        selected.faults = (0..3)
            .flat_map(|index| {
                [
                    (index, "task-execution-failure"),
                    (index, "create-task-before-worker-hold"),
                ]
            })
            .collect();
        let plan = owner
            .freeze_remote_writer_sender(
                vec![selected, spec("INSERT INTO t VALUES (1)")],
                0,
                3,
                deadline(),
            )
            .unwrap();
        let chosen = owner.take(0).unwrap();
        assert_eq!(chosen.faults.len(), 6);
        assert!(owner.take(1).unwrap().faults.is_empty());
        let summary = plan.planned_launch_summaries();
        let launches = summary.as_array().unwrap();
        for index in 0..3 {
            let backend = launches
                .iter()
                .find(|launch| launch["role"] == format!("be-{index}"))
                .unwrap();
            let actions = backend["grants"]
                .as_array()
                .unwrap()
                .iter()
                .map(|grant| grant["action"].as_str().unwrap())
                .collect::<BTreeSet<_>>();
            assert_eq!(
                actions,
                BTreeSet::from(["task-execution-failure", "create-task-before-worker-hold"])
            );
        }
        assert_eq!(chosen.deadline, plan.deadline());
    }

    #[test]
    fn same_sql_has_separate_once_submissions_and_fault_does_not_spill_to_baseline() {
        let owner = SqlIntentOwner::default();
        let mut fault = spec("SELECT sleep(10)");
        fault.faults.push((0, "create-task-rejected-after-apply"));
        let plan = owner
            .freeze(vec![fault, spec("SELECT sleep(10)")], &[], 3, deadline())
            .unwrap();
        let selected = owner.take(0).unwrap();
        let baseline = owner.take(1).unwrap();
        assert_ne!(selected.token, baseline.token);
        assert_eq!(selected.faults.len(), 1);
        assert!(baseline.faults.is_empty());
        assert!(owner.take(0).is_err());
        assert!(owner.take(2).is_err());
        assert_eq!(selected.deadline, plan.deadline());
        assert!(
            selected
                .verify_submission("SELECT sleep(10)", plan.deadline())
                .is_ok()
        );
        assert!(
            selected
                .verify_submission("SELECT sleep(11)", plan.deadline())
                .is_err()
        );
        assert!(
            selected
                .verify_submission(
                    "SELECT sleep(10)",
                    plan.deadline() + std::time::Duration::from_millis(1)
                )
                .is_err()
        );
    }
    #[test]
    fn attempt_refinement_is_finite_and_never_mixes_first_actual_with_explicit() {
        let owner = SqlIntentOwner::default();
        let mut statement = spec("SELECT 1");
        statement.observations = vec![
            (
                0,
                novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                Some(1),
            ),
            (
                0,
                novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                Some(2),
            ),
        ];
        let plan = owner
            .freeze(vec![statement], &[0, 1, 2], 3, deadline())
            .unwrap();
        let summaries = plan.planned_launch_summaries();
        let launches = summaries.as_array().unwrap();
        for index in 0..3 {
            let worker_launches = launches
                .iter()
                .filter(|launch| launch["role"] == format!("be-{index}"))
                .collect::<Vec<_>>();
            assert_eq!(worker_launches.len(), 2);
            assert_ne!(
                worker_launches[0]["session_id"],
                worker_launches[1]["session_id"]
            );
            assert_eq!(worker_launches[1]["ordinary"], true);
            assert!(worker_launches[1]["grants"].as_array().unwrap().is_empty());
        }
        let frozen = owner.frozen.lock().unwrap();
        assert_eq!(frozen.as_ref().unwrap()._replacement_references.len(), 3);
        assert_eq!(
            frozen.as_ref().unwrap().statements[0].deadline,
            plan.deadline()
        );
        drop(frozen);
        let owner = SqlIntentOwner::default();
        let mut mixed = spec("SELECT 1");
        mixed.observations = vec![
            (
                0,
                novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                None,
            ),
            (
                0,
                novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                Some(2),
            ),
        ];
        assert!(owner.freeze(vec![mixed], &[], 3, deadline()).is_err());
        assert!(owner.take(0).is_err());
    }
    #[test]
    fn oversized_role_declaration_is_rejected_before_owner_publication() {
        let owner = SqlIntentOwner::default();
        use novarocks_observation_markers::ObservationAction::{TaskProtocol, WriterMarker};

        let statements = (0..64)
            .map(|_| {
                let mut statement = spec("SELECT 1");
                // Explicit attempts grow the role declaration without adding statements.
                statement.observations = (0..3)
                    .flat_map(|backend| {
                        (1..=16).flat_map(move |attempt| {
                            [TaskProtocol, WriterMarker]
                                .map(|action| (backend, action.as_str(), Some(attempt)))
                        })
                    })
                    .collect();
                statement
            })
            .collect();
        let error = owner.freeze(statements, &[], 3, deadline()).err().unwrap();
        assert_eq!(
            error.to_string(),
            "selected role declaration exceeds its bounded input size"
        );
        assert!(owner.take(0).is_err());
    }
}
